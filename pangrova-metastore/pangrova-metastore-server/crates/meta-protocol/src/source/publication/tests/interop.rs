//! Independent reciprocal vectors from the original Java managed source producer.
use crate::{
    command::{InstantValue, MetaScopeRoute},
    root::directory::{EXECUTION_OWNER_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::acl::TableIdentity,
    source::prepare::{SourcePrepareAction, SourcePrepareIntent},
    source::publication::{
        test_transport_actor, SourceAcceptIntent, SourceAuthorityCommand, SourceIdentity,
        SourceIntent,
    },
    source::stage::{
        state::{SourceStageAction, SourceStageIntent},
        OriginalStageIssue, StageWorker,
    },
    worker::{WorkerFence, WorkerIdentity},
};
use sha2::{Digest, Sha256};

fn hex(v: &[u8]) -> String {
    v.iter().map(|b| format!("{b:02x}")).collect()
}
fn sha(v: &[u8]) -> String {
    hex(&Sha256::digest(v))
}
fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}

#[test]
fn original_java_source_preparation_acceptance_and_stage_vectors() {
    let source = SourceIdentity {
        table: TableIdentity {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "raw".into(),
            table: "events".into(),
        },
        table_id: "table-id".into(),
        dataset_uri: "s3://bucket/dataset".into(),
        generation: 1,
        deployment_incarnation: "deployment".into(),
        deployment_revision: 7,
        exact_storage_scope_sha256: [0xaa; 32],
    };
    let write = SourcePrepareIntent {
        source: source.clone(),
        execution_scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        execution_id: "query".into(),
        principal: "writer".into(),
        owner_id: "coord".into(),
        owner_incarnation: "inc".into(),
        fence: 5,
        coordinator_enrollment_revision: 6,
        coordinator_certificate_sha256: [4; 32],
        fingerprint: [5; 32],
        expected_base_head_revision: 8,
        expected_base_version: 9,
        exact_elected_journal_sha256: [6; 32],
        action: SourcePrepareAction::Allocate,
    };
    let seal = SourcePrepareIntent {
        action: SourcePrepareAction::Seal {
            selected_stage_sha256: [0x0b; 32],
        },
        ..write.clone()
    };
    let allocation_op = write.operation_id().unwrap();
    let seal_op = seal.operation_id().unwrap();
    let accept = SourceAcceptIntent {
        source,
        execution_scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        execution_id: "query".into(),
        principal: "writer".into(),
        owner_id: "coord".into(),
        owner_incarnation: "inc".into(),
        fence: 5,
        coordinator_certificate_sha256: [4; 32],
        coordinator_enrollment_revision: 6,
        fingerprint: [5; 32],
        authorization_receipt_sha256: [7; 32],
        elected_fragments_sha256: [8; 32],
        seal_receipt_sha256: [9; 32],
        candidate_sha256: [0x0a; 32],
        expected_base_head_revision: 8,
        expected_base_version: 9,
            genesis_sql: None,
    };
    // The previously invalid zero head marker is confined to the explicit foreground SQL genesis.
    let mut genesis=accept.clone();
    genesis.expected_base_head_revision=1;
    genesis.expected_base_version=0;
    genesis.genesis_sql=Some(Box::new(crate::source::publication::GenesisSqlPermit{
        table_uuid:genesis.source.table_uuid().unwrap(),acceptance:[0x21;32],authorization_revision:7,rule_revision:0,quality:None,
    }));
    let bound=SourceIntent::Accept(genesis.clone());
    let bytes=bound.encode_body().unwrap();
    assert_eq!(SourceIntent::decode_body(22,&bytes).unwrap(),bound);
    assert!(SourceIntent::decode_body(22,&bytes[..bytes.len()-1]).is_err());
    genesis.genesis_sql.as_mut().unwrap().table_uuid[0]^=1;
    assert!(SourceIntent::Accept(genesis.clone()).encode_body().is_err());
    genesis.genesis_sql.as_mut().unwrap().table_uuid=genesis.source.table_uuid().unwrap();
    genesis.expected_base_version=1;
    assert!(SourceIntent::Accept(genesis).encode_body().is_err());
    let stage = |action| {
        SourceIntent::Stage(SourceStageIntent {
            write: write.clone(),
            accepted_actor_certificate_sha256: [4; 32],
            action,
        })
    };
    let mut start = Sha256::new();
    start.update(b"PANGROVA-META-ORIGINAL-STAGE-START-V17\0");
    start.update([5; 32]);
    start.update(2u16.to_be_bytes());
    start.update(b"start");
    let issue = OriginalStageIssue {
        allocation_sha256: [0x0c; 32],
        signed_release_sha256: [0x0d; 32],
        request_sha256: [0x0e; 32],
        producer: StageWorker {
            fence: WorkerFence {
                identity: WorkerIdentity {
                    worker_id: "worker".into(),
                    admission_domain_id: "10101010-1010-1010-1010-101010101010".into(),
                    incarnation_id: "11111111-1111-1111-1111-111111111111".into(),
                },
                generation: 1,
                token: 2,
            },
            certificate_sha256: [0x12; 32],
            enrollment_revision: 3,
            registration_revision: 4,
        },
        invocation_id: "invocation".into(),
        transaction_uuid: [0x13; 16],
        timestamp_nanos: 100,
        stage_bytes: 1024,
        metadata_bytes: 65536,
    };
    let vectors = [
        (
            SourceIntent::Prepare(write.clone()),
            allocation_op,
            28,
            301,
            "ed97e9c08ac50732a15b0b8653d4eb14118172d76101e934124f0e12d8a94a00",
            "55a1e4d3c2e2dae63bebf4f6cabeccc08ce93973ee3d72189ce3ab984f1ff1e4",
            "c4a9796e154cefedcb3d5488497ca9e4bb7908edc38581ff01993ae58449f958",
        ),
        (
            SourceIntent::Prepare(seal),
            seal_op,
            28,
            333,
            "236fa353454bcd87656cee82e169e9aeb7aaea3a48890572f0a4549841816a70",
            "ea517dae63340f66c530d5f2bbd1aadf40d086dc2f5e56484204db131081dd21",
            "53109fd9d48d61c493c8487fb097017956235435374ad495ea9336ec820aed39",
        ),
        (
            SourceIntent::Accept(accept),
            b"accept".to_vec(),
            22,
            396,
            "ef82cffba924b23bab1f62439e43036a485a669a114f662cb386fe79d3f808f9",
            "616363657074",
            "21037322775f10fd7ffb12b1eee1b0689f3d88e520df01bf2023e000f1587823",
        ),
        (
            stage(SourceStageAction::Start {
                verifier:None,
                ordinal: 2,
                original_start_sha256: start.finalize().into(),
            }),
            b"start".to_vec(),
            29,
            368,
            "79e0d2bebf0b36e4175e35b7e3e8f70518232e2db0b588038d7cf67578b55054",
            "7374617274",
            "2374804efcd8223c4eacca266b28b654a73c53afc0df87d285606a5a8c457623",
        ),
        (
            stage(SourceStageAction::FrameStart),
            b"frame-start".to_vec(),
            29,
            334,
            "77439952853056f007238658f425c2feacedfce85f50eecede4bc08ba90f07fd",
            "6672616d652d7374617274",
            "8e660c4d390ccdbf524cb3ca5d0e145b8016799205d17ec2079167472ca6f3e3",
        ),
        (
            stage(SourceStageAction::Issue(issue)),
            b"issue".to_vec(),
            29,
            630,
            "fe108913e9645c5b91c64747752badf54837916f61496739b6d2384859e714a9",
            "6973737565",
            "acd1a13748f361de574edbcc279109f098b2bba5fee2c5069128e3d7aa5354fc",
        ),
    ];
    for (intent, operation_id, tag, bytes, body_sha, op_sha, intent_sha) in vectors {
        let raw = intent.encode_body().unwrap();
        assert_eq!(raw.len(), bytes);
        assert_eq!(sha(&raw), body_sha);
        assert_eq!(hex(&operation_id), op_sha);
        assert_eq!(SourceIntent::decode_body(tag, &raw).unwrap(), intent);
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 2,
        };
        let transport_actor = test_transport_actor(&intent, &route);
        let command = SourceAuthorityCommand {
            route,
            operation_id,
            absolute_deadline: at(20),
            intent,
            transport_actor,
            intent_sha256: [0; 32],
            observed_at: at(10),
            activation_version: 1,
            archive_evidence: None,
        };
        assert_eq!(command.discriminator(), tag);
        assert_eq!(hex(&command.digest().unwrap()), intent_sha);
        let mut trailing = raw;
        trailing.push(0);
        assert!(SourceIntent::decode_body(tag, &trailing).is_err());
    }
}

#[test]
fn original_java_source_task_and_frame_vectors() {
    use crate::object::{ImmutableObjectRef, ImmutableObjectTarget, ObjectProvider};
    use crate::source::task::{
        OriginalSourceTask, OriginalSourceTaskPlan, OriginalTaskOwner, OriginalTaskSource,
        OriginalTaskTerminal, SourceTaskAction, SourceTaskFrameIntent, SourceTaskIntent,
        TaskFrameAction, TaskFrameRole,
    };
    let source = SourceIdentity {
        table: TableIdentity {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "raw".into(),
            table: "events".into(),
        },
        table_id: "table-id".into(),
        dataset_uri: "s3://bucket/dataset".into(),
        generation: 1,
        deployment_incarnation: "deployment".into(),
        deployment_revision: 7,
        exact_storage_scope_sha256: [0xaa; 32],
    };
    let owner = OriginalTaskOwner {
        source: OriginalTaskSource::Lance(source),
        execution_scope: EXECUTION_OWNER_SCOPE.to_vec(),
        execution: "query".into(),
        principal: "writer".into(),
        owner: "coord".into(),
        owner_incarnation: "inc".into(),
        fence: 5,
        coordinator_certificate_sha256: [4; 32],
        coordinator_enrollment_revision: 6,
        query_admission_sha256: [0x14; 32],
        authorization_receipt_sha256: [0x15; 32],
        base_head_revision: 8,
        base_version: 9,
        base_schema_sha256: [0x16; 32],
    };
    let object = |key: &str, version: &str, size_bytes: i64, content: u8| ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [0x18; 32],
        object_key: key.into(),
        version_id: version.into(),
        size_bytes,
        content_sha256: [content; 32],
    };
    let plan = OriginalSourceTaskPlan {
        authority: owner.clone(),
        logical_allocation_sha256: [0x17; 32],
        original_write_binding: object("frames/logical", "v1", 64, 0x19),
        partitions: vec![(0, 1)],
    };
    assert_eq!(
        hex(&plan.commitment().unwrap()),
        "b447f7aab5d8081f98d5989681af6f9aaaba4b100864becdfd9449ebafcbed32"
    );
    original_retained_file_subject(&plan);
    let request = object("frames/request", "v2", 128, 0x1e);
    let task = OriginalSourceTask {
        execution: "query".into(),
        task_id: "task".into(),
        stage: 0,
        partition: 1,
        plan_sha256: plan.commitment().unwrap(),
        worker: StageWorker {
            fence: WorkerFence {
                identity: WorkerIdentity {
                    worker_id: "worker".into(),
                    admission_domain_id: "10101010-1010-1010-1010-101010101010".into(),
                    incarnation_id: "11111111-1111-1111-1111-111111111111".into(),
                },
                generation: 1,
                token: 2,
            },
            certificate_sha256: [0x12; 32],
            enrollment_revision: 3,
            registration_revision: 4,
        },
        admission_seal_sha256: [0x1a; 32],
        attempt_sha256: [0x1b; 32],
        issued_task_sha256: [0x1c; 32],
        physical_inventory_sha256: [0x1d; 32],
        exact_request: request.clone(),
        deadline_epoch_ms: 19000,
        terminal: None,
    };
    let terminal = OriginalTaskTerminal {
        report_sequence: 1,
        report_sha256: [0x1f; 32],
        winner: object("frames/winner", "v3", 256, 0x20),
        rows: 2,
        bytes: 128,
        objects: 1,
    };
    let command = |action, actor| {
        SourceIntent::Task(SourceTaskIntent {
            plan: plan.clone(),
            accepted_actor_certificate_sha256: [actor; 32],
            action,
        })
    };
    let role = TaskFrameRole::Request {
        stage: 0,
        partition: 1,
        task: "task".into(),
    };
    let frame = |action| {
        SourceIntent::TaskFrame(SourceTaskFrameIntent {
            owner: owner.clone(),
            role: role.clone(),
            accepted_actor_certificate_sha256: [4; 32],
            action,
        })
    };
    let target = ImmutableObjectTarget {
        provider: ObjectProvider::S3,
        scope_sha256: [0x18; 32],
        object_key: "frames/request".into(),
        size_bytes: 128,
        content_sha256: [0x1e; 32],
    };
    let vectors = [
        (
            command(SourceTaskAction::FreezePlan, 4),
            "freeze",
            502,
            "4a8fbfd459e825e6cfcff9c007a7a46e8dc865732069f93fae27d09551d5423e",
            "32dab915064e92f6881897b23dedfc9469cc032300ed8cd1606ff968ff779bb2",
        ),
        (
            command(SourceTaskAction::Issue { task: Box::new(task) }, 4),
            "issue",
            933,
            "e061296ee76af1ec628daca87802a3b5ae2aaeedaefb849b548d43281fbf2be5",
            "23aec1a3570df1896485c6cd5f6da858cf6aaedf0b9adda46c930c7a883952a2",
        ),
        (
            command(
                SourceTaskAction::Finish {
                    task_id: "task".into(),
                    terminal,
                },
                0x12,
            ),
            "finish",
            660,
            "45181a6ba10d7e44cb6c2743c7178ac1ac2a7c5fb926abac8c08197f8b39d805",
            "81ed00e79d95668c3a9ae578a6c76bc2ca0e53c29965b2b2baee7fe75784255d",
        ),
        (
            command(
                SourceTaskAction::Elect {
                    fingerprint: [5; 32],
                },
                4,
            ),
            "elect",
            534,
            "36b549dbb1b704bbdc2ebf8eb1077a9d59c2f24f777a0516c64c10a17ca6a29d",
            "9fa883239e2100f282073b77637649b0cf945c91b6dd5cec31e4ae9de9755fa6",
        ),
        (
            frame(TaskFrameAction::Reserve { target }),
            "reserve",
            471,
            "443d6618cefe95984ec1ddd5970a2e416246b1a3df21089c74bcc9c6fbbafeca",
            "0f51a9dc22a04f9ae6ebf3a27c174a6f5b5346883944a1ae466f82b2bdba6297",
        ),
        (
            frame(TaskFrameAction::Start),
            "start",
            382,
            "ccbb4623d413667593871088069fbcabdb0640b322a697a296fd971678782800",
            "8ffd8fab5ae87ef15a0afeefc3952595ebaa19d63cb0edebca6d5b6df4df85bc",
        ),
        (
            frame(TaskFrameAction::Ack {
                start_sha256: [0x21; 32],
                revision: request.clone(),
            }),
            "ack",
            507,
            "8b166032ca80b1933074829360572607ffb332f506d5b69306f2aa3c77639f65",
            "96ba830206bdb14fa716a7424446abfc742dcd568658966677d9a3f56dd537f1",
        ),
        (
            frame(TaskFrameAction::Verify {
                start_sha256: [0x21; 32],
                revision: request,
            }),
            "verify",
            507,
            "ed1d197865f958f7cff9cf1055b38bb080ade96ace879ef6bd63085df283adee",
            "13212d9e0a1d518d4137c81c4bc373e605f3fc8ead8fe4a93d89fe7cbcd5089f",
        ),
    ];
    for (intent, operation, bytes, body_sha, intent_sha) in vectors {
        let raw = intent.encode_body().unwrap();
        assert_eq!(raw.len(), bytes);
        assert_eq!(sha(&raw), body_sha);
        assert_eq!(SourceIntent::decode_body(30, &raw).unwrap(), intent);
        assert_eq!(raw[1], 1); // one exact original Lance source discriminator
        let mut untagged = raw.clone();
        untagged.remove(1);
        assert!(SourceIntent::decode_body(30, &untagged).is_err());
        let mut unknown = raw.clone();
        unknown[1] = 0xff;
        assert!(SourceIntent::decode_body(30, &unknown).is_err());
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 2,
        };
        let transport_actor = test_transport_actor(&intent, &route);
        let command = SourceAuthorityCommand {
            route,
            operation_id: operation.as_bytes().to_vec(),
            absolute_deadline: at(20),
            intent,
            transport_actor,
            intent_sha256: [0; 32],
            observed_at: at(10),
            activation_version: 1,
            archive_evidence: None,
        };
        assert_eq!(command.discriminator(), 30);
        assert_eq!(hex(&command.digest().unwrap()), intent_sha);
        let mut trailing = raw;
        trailing.push(0);
        assert!(SourceIntent::decode_body(30, &trailing).is_err());
    }
}

fn original_retained_file_subject(original: &crate::source::task::OriginalSourceTaskPlan) {
    use crate::source::{
        query::{OriginalQueryAdmission, QueryOrigin},
        session::{SqlOwner, SqlProperties},
        subject::{SourceSubjectAttestation, SubjectAuthority},
        task::OriginalTaskSource,
    };
    let actor = SqlOwner { tenant: "tenant".into(), principal: "writer".into() };
    let admission = OriginalQueryAdmission {
        scoped_request_fingerprint: QueryOrigin::Ordinary.scoped_fingerprint(&actor, [0x12; 32]),
        owner: actor, query_operation_id: b"query".to_vec(), origin: QueryOrigin::Ordinary,
        admitted_at: at(3), expires_at: at(40), raw_request_fingerprint: [0x12; 32],
        effective_properties_sha256: SqlProperties(vec![]).commitment().unwrap(),
    };
    assert!(admission.evidence().is_err());
    let mut plan = original.clone();
    plan.authority.source = OriginalTaskSource::LanceRetainedFile {
        input: [0x20; 32], target: Box::new(original.source.lance().unwrap().clone()),
    };
    plan.partitions = vec![(0, 0)];
    plan.authority.query_admission_sha256 = admission.commitment().unwrap();
    let mut subject = SourceSubjectAttestation {
        tenant: "tenant".into(), principal: "writer".into(), query_operation_id: b"query".to_vec(),
        authenticated_at: at(2), admitted_at: at(3), expires_at: at(20),
        issuer_certificate_sha256: [0x36; 32], issuer_enrollment_revision: 7,
        original_query_admission_sha256: plan.query_admission_sha256,
        statement_sha256: plan.commitment().unwrap(),
        authority: SubjectAuthority::RetainedFile(Box::new(plan.clone())),
    };
    assert_eq!(hex(&subject.commitment().unwrap()),
        "c48e513919faf699bf589ee20752bcd7bc7583e0df2b730ecc1e89cb8b9b6bf7");
    assert_eq!(SourceSubjectAttestation::decode(&subject.encode(11).unwrap()).unwrap().1, subject);
    assert!(admission.subject_evidence(&subject).is_ok());
    plan.authority.source = original.source.clone();
    subject.statement_sha256 = plan.commitment().unwrap();
    subject.authority = SubjectAuthority::RetainedFile(Box::new(plan));
    assert!(subject.commitment().is_err());
    subject.authority = SubjectAuthority::Session { id: [1; 16], revision: 0 };
    assert!(admission.subject_evidence(&subject).is_err());
}
