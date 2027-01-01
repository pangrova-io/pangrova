// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{object::ImmutableObjectTarget, source::publication::SourceCell};
use crate::{object::ObjectProvider, source::acl::TableIdentity};
use meta_capability::original_v2::pangrova::protocol::v2::{
    Checksum, ExecutionOwnerIdentity, ProtocolVersion, TaskAttemptId, WorkerExecutionIdentity,
};

fn issue() -> Issue {
    let attempt = TaskAttemptId {
        task_id: "ordinary-write".into(),
        query_or_job_id: "query".into(),
        plan_epoch: 1,
        control_epoch: 1,
        fencing_token: 1,
        execution_owner: Some(ExecutionOwnerIdentity {
            owner_id: "c".into(),
            owner_incarnation: "i".into(),
            fencing_token: 1,
        }),
        worker_execution_identity: Some(WorkerExecutionIdentity {
            admission_domain_id: "a".into(),
            incarnation_id: "b".into(),
        }),
        ..Default::default()
    };
    let seal = TaskAdmissionSealRequest {
        protocol: Some(ProtocolVersion {
            major: 2,
            ..Default::default()
        }),
        attempt: Some(attempt.clone()),
        canonical_request_checksum: Some(Checksum {
            algorithm: 1,
            digest: vec![4; 32],
        }),
        deadline_epoch_ms: 123,
    };
    let key = format!(
        "t/data/attempt-{}.lance",
        hex(&digest(&attempt.encode_to_vec()))
    );
    Issue {
        allocation: Allocation {
            source: SourceIdentity {
                table: TableIdentity {
                    tenant: "tenant".into(),
                    catalog: "lake".into(),
                    schema: "sales".into(),
                    table: "orders".into(),
                },
                table_id: "12345678-1234-4567-9abc-def123456789".into(),
                dataset_uri: "s3://bucket/t".into(),
                generation: 1,
                deployment_incarnation: "catalog".into(),
                deployment_revision: 1,
                exact_storage_scope_sha256: [3; 32],
            },
            principal: "writer".into(),
            write_id: "12345678-1234-4567-9abc-def123456788".into(),
            revision: 1,
            schema: [7; 32],
            authorization: [8; 32],
            source_digest: [9; 32],
            manifest: None,
            base_version: 0,
            files: 2,
            data_limit: 128,
            transaction_limit: 128,
            seal: seal.encode_to_vec(),
        },
        index: 1,
        empty: false,
        target: ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: [3; 32],
            object_key: key,
            size_bytes: 64,
            content_sha256: [6; 32],
        },
    }
}

fn reserve(issue: &Issue) -> Command {
    Command {
        certificate: [1; 32],
        enrollment: 1,
        actor: "c".into(),
        incarnation: "i".into(),
        fingerprint: issue.allocation.fingerprint(),
        template_sha256: issue.template().unwrap(),
        index: issue.index,
        action: Action::Reserve(Box::new(issue.clone())),
    }
}

#[test]
fn ordinary_start_does_not_reenter_and_ack_cannot_change_the_target_or_provider_version() {
    let issue = issue();
    let mut cmd = reserve(&issue);
    let reserved = cmd.apply(None).unwrap();
    cmd.action = Action::Start;
    let started = cmd.apply(Some(&reserved)).unwrap();
    let raw = SourceCell::LanceOrdinarySlot(Box::new(started.clone()))
        .encode(9)
        .unwrap();
    let (_, SourceCell::LanceOrdinarySlot(current)) = SourceCell::decode(&raw).unwrap() else {
        panic!()
    };
    assert_eq!(started, *current);
    assert_ne!(current.key(1).unwrap(), current.key(2).unwrap());
    assert!(cmd.apply(Some(&current)).is_err());
    let original = ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [3; 32],
        object_key: issue.target.object_key.clone(),
        size_bytes: 64,
        version_id: "original".into(),
        content_sha256: [6; 32],
    };
    cmd.action = Action::Acknowledge(original.clone());
    assert!(cmd.custody_only());
    assert!(cmd.apply(Some(&reserved)).is_err());
    let ack = cmd.apply(Some(&current)).unwrap();
    assert_eq!(cmd.apply(Some(&ack)).unwrap(), ack);
    let mut foreign = cmd.clone();
    foreign.enrollment = 2;
    assert!(foreign.apply(Some(&current)).is_err());
    foreign = cmd.clone();
    foreign.template_sha256[0] ^= 1;
    assert!(foreign.apply(Some(&current)).is_err());
    let mut swapped = original.clone();
    swapped.version_id = "other".into();
    cmd.action = Action::Acknowledge(swapped);
    assert!(cmd.apply(Some(&ack)).is_err());
    let mut changed = original.clone();
    changed.scope_sha256 = [4; 32];
    cmd.action = Action::Acknowledge(changed);
    assert!(cmd.apply(Some(&current)).is_err());
    cmd.action = Action::Verify(original.clone(), [7; 32]);
    assert!(!cmd.custody_only());
    assert!(cmd.apply(Some(&ack)).is_err());
    cmd.action = Action::Verify(original.clone(), [6; 32]);
    let verified = cmd.apply(Some(&ack)).unwrap();
    cmd.action = Action::Acknowledge(original);
    assert_eq!(cmd.apply(Some(&verified)).unwrap(), verified);
}

#[test]
fn ordinary_slot_is_unique_by_seal_and_ordinal_and_rejects_a_different_assignment() {
    let mut output = issue();
    let first = reserve(&output).apply(None).unwrap();
    let window = output.allocation.window("query".into()).unwrap();
    output.target.content_sha256 = [8; 32];
    let changed = reserve(&output);
    assert_eq!(
        first.key(1).unwrap(),
        changed.apply(None).unwrap().key(1).unwrap()
    );
    assert!(changed.apply(Some(&first)).is_err());
    output.allocation.authorization = [1; 32];
    assert_ne!(window, output.allocation.window("query".into()).unwrap());
    output.index = 2;
    assert!(reserve(&output).apply(None).is_err());
    output.target.object_key = output.target.object_key.replace(".lance", "-001.lance");
    let second = reserve(&output).apply(None).unwrap();
    assert!(!first.owns(&second));
    output.index = 3;
    assert!(reserve(&output).apply(None).is_err());
}

#[test]
fn original_publication_must_retain_transaction_then_manifest_through_recovery() {
    use crate::source::{
        publication::DdlExecutionOwner,
        quality::{QualityScope, QualityTarget, WriteQualityQuery},
    };
    let source = issue().allocation.source;
    let target = QualityTarget {
        tenant: source.table.tenant.clone(),
        catalog: source.table.catalog.clone(),
        catalog_incarnation: source.deployment_incarnation.clone(),
        schema: source.table.schema.clone(),
        table: source.table.table.clone(),
        table_uuid: source.table_uuid().unwrap(),
    };
    let owner = DdlExecutionOwner {
        execution_id: "query".into(),
        owner_id: "c".into(),
        owner_incarnation: "i".into(),
        fence: 1,
        coordinator_certificate_sha256: [1; 32],
        coordinator_enrollment_revision: 1,
    };
    let scope = QualityScope {
        target,
        principal: "writer".into(),
        authorization_revision: 1,
        catalog_revision: 1,
    };
    let v = Publication {
        query: WriteQualityQuery {
            scope,
            owner,
            acceptance_sha256: [2; 32],
            commit_fingerprint: [3; 32],
            expected_head_revision: 1,
        },
        rule_revision: 0,
        proof: None,
        invocation: [4; 16],
        request: [5; 32],
        worker: "worker".into(),
        endpoint: "https://worker:443".into(),
        domain: "a".into(),
        incarnation: "b".into(),
        timestamp: 1,
        version: 0,
        rows: 10,
        next_payload_sha256: [6; 32],
        winners: vec![Winner {
            seal: [7; 32],
            rows: 10,
            transaction: [8; 32],
        }],
        stage_projection: None,
        joined: [9; 32],
        transaction_bytes: 12,
        transaction_sha256: [10; 32],
        manifest_bytes: 15,
        manifest_sha256: [11; 32],
    };
    // Ordinary bytes stay canonical. Only the Stage candidate may carry the real joined reader digest.
    let mut stage = v.clone();
    stage.version = 1;
    stage.stage_projection = Some(([27; 32], [27; 32]));
    let mut bytes = vec![];
    stage.append(&mut bytes).unwrap();
    assert_eq!(Publication::read(&mut Cursor::new(&bytes)).unwrap(), stage);
    assert_eq!(stage.issued().stage_projection, Some(([27; 32], [0; 32])));
    stage.stage_projection = Some(([27; 32], [28; 32]));
    assert!(stage.append(&mut vec![]).is_err());
    let objects = [0, 1].map(|index| {
        let t = v.target(&source, index).unwrap();
        ImmutableObjectRef {
            provider: t.provider,
            scope_sha256: t.scope_sha256,
            object_key: t.object_key,
            version_id: format!("version-{index}"),
            size_bytes: t.size_bytes,
            content_sha256: t.content_sha256,
        }
    });
    let mut state = PublicationState {
        name_revision: None,
        source,
        original: v.issued(),
        phases: [Phase::Reserved, Phase::Reserved],
        sealed: false,
        published: false,
    };
    assert!(state.clone().advance(&v, 0, &Finish::Start).is_err());
    state = state.advance(&v, 0, &Finish::Reserve).unwrap();
    assert!(state.clone().advance(&v, 1, &Finish::Start).is_err());
    for (i, obj) in objects.iter().enumerate() {
        let index = i as u32;
        state = state.advance(&v, index, &Finish::Start).unwrap();
        let bytes = SourceCell::LancePublication(Box::new(state.clone()))
            .encode(12)
            .unwrap();
        let (_, SourceCell::LancePublication(recovered)) = SourceCell::decode(&bytes).unwrap()
        else {
            panic!()
        };
        state = *recovered;
        assert!(state.clone().advance(&v, index, &Finish::Start).is_err());
        assert!(state.clone().advance(&v, index, &Finish::Seal).is_err());
        state = state.advance(&v, index, &Finish::Ack(obj.clone())).unwrap();
        let mut changed = obj.clone();
        changed.version_id.push('x');
        assert!(state
            .clone()
            .advance(&v, index, &Finish::Verify(changed))
            .is_err());
        state = state
            .advance(&v, index, &Finish::Verify(obj.clone()))
            .unwrap();
        assert!(state.root().is_err());
    }
    let commit = Finish::Publish(Box::new(objects.clone()));
    assert!(state.clone().advance(&v, 0, &commit).is_err());
    let sealed = state.advance(&v, 0, &Finish::Seal).unwrap();
    let mut swapped = objects.clone();
    swapped.swap(0, 1);
    assert!(sealed
        .clone()
        .advance(&v, 0, &Finish::Publish(Box::new(swapped)))
        .is_err());
    let done = sealed.advance(&v, 0, &commit).unwrap();
    assert_eq!(done.root().unwrap().manifest, objects[1]);
    assert_eq!(done.root().unwrap().transaction, objects[0]);
    // A bound publication retains the original physical owner. Its elected
    // slots must still match the actual logical name inside the accepted SQL.
    let mut moved = done.clone();
    moved.source.table.table = "birth_name".into();
    let encode =
        |row: &PublicationState| SourceCell::LancePublication(Box::new(row.clone())).encode(17);
    assert!(encode(&moved).is_err());
    moved.name_revision = Some(8);
    let raw = encode(&moved).unwrap();
    let (at, SourceCell::LancePublication(restored)) = SourceCell::decode(&raw).unwrap() else {
        panic!("missing renamed publication");
    };
    assert_eq!(at, 17);
    assert_eq!(*restored, moved);
    assert_eq!(restored.logical_source(), done.source);
    assert_eq!(restored.root().unwrap(), done.root().unwrap());
    moved.source.table.tenant = "other".into();
    assert!(encode(&moved).is_err());
    assert!(done.advance(&v, 0, &commit).is_err());
}
