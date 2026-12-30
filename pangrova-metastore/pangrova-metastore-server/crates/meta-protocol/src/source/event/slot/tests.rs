// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{object::ImmutableObjectTarget, source::publication::SourceCell};
use meta_capability::original_v2::pangrova::protocol::v2::{
    Checksum, ExecutionOwnerIdentity, ProtocolVersion, TaskAttemptId, WorkerExecutionIdentity,
};

fn issue() -> Issue {
    let attempt = TaskAttemptId {
        task_id: "stream-read".into(),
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
    let allocation_id = "12345678-1234-5678-9abc-def123456789".to_string();
    let path = format!(
        "_pangrova/realtime-staging/{allocation_id}/attempt-{}/fragment-{}.arrow",
        hex(&[4; 32]),
        hex(&[6; 32])
    );
    let mut fragment = RealtimeEventStageReceipt {
        attempt: Some(attempt),
        allocation_id,
        canonical_request_sha256: vec![4; 32],
        content_sha256: vec![6; 32],
        source_provider: "kafka".into(),
        source_incarnation: "cluster".into(),
        topic: "orders".into(),
        last_offset_exclusive: 2,
        rows: 2,
        relative_path: path.clone(),
        ..Default::default()
    };
    fragment.shard_id = shard(&fragment).unwrap().to_vec();
    Issue {
        tenant: "tenant".into(),
        principal: "principal".into(),
        stream: "orders".into(),
        checkpoint: [2; 16],
        epoch: 0,
        term: 1,
        max_bytes: 128,
        table_id: "table".into(),
        catalog_revision: 2,
        membership: [7; 32],
        manifest: [8; 32],
        store: "store".into(),
        target: ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: [3; 32],
            object_key: format!("t/{path}"),
            size_bytes: 64,
            content_sha256: [6; 32],
        },
        seal: seal.encode_to_vec(),
        fragment: fragment.encode_to_vec(),
    }
}

#[test]
fn original_event_effect_starts_once_even_after_restore_and_only_exact_ack_advances() {
    let issue = issue();
    let mut cmd = Command {
        certificate: [1; 32],
        enrollment: 1,
        actor: "c".into(),
        incarnation: "i".into(),
        fingerprint: issue.fingerprint(),
        template_sha256: issue.template().unwrap(),
        action: Action::Reserve(Box::new(issue.clone())),
    };
    let reserved = cmd.apply(None).unwrap();
    cmd.action = Action::Start;
    let started = cmd.apply(Some(&reserved)).unwrap();
    let bytes = SourceCell::EventSlot(Box::new(started.clone()))
        .encode(9)
        .unwrap();
    let (_, SourceCell::EventSlot(current)) = SourceCell::decode(&bytes).unwrap() else {
        panic!()
    };
    assert_eq!(started, *current);
    assert!(cmd.apply(Some(&current)).is_err());
    let original = ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [3; 32],
        object_key: issue.target.object_key.clone(),
        size_bytes: 64,
        content_sha256: [6; 32],
        version_id: "original".into(),
    };
    cmd.action = Action::Acknowledge(original.clone());
    assert!(cmd.apply(Some(&reserved)).is_err());
    let ack = cmd.apply(Some(&current)).unwrap();
    cmd.action = Action::Verify(original.clone(), [8; 32]);
    assert!(cmd.apply(Some(&ack)).is_err());
    cmd.action = Action::Verify(original.clone(), [6; 32]);
    let verified = cmd.apply(Some(&ack)).unwrap();
    cmd.action = Action::Acknowledge(original.clone());
    assert_eq!(cmd.apply(Some(&verified)).unwrap(), verified);
    cmd.action = Action::Acknowledge(ImmutableObjectRef {
        version_id: "other".into(),
        ..original
    });
    assert!(cmd.apply(Some(&verified)).is_err());
}

#[test]
fn original_event_template_covers_size_path_scope_and_fragment() {
    let initial = issue();
    let mut changed = initial.clone();
    changed.target.size_bytes += 1;
    assert_ne!(initial.template().unwrap(), changed.template().unwrap());
    let mut changed = initial.clone();
    changed.target.scope_sha256 = [5; 32];
    assert_ne!(initial.template().unwrap(), changed.template().unwrap());
    let mut changed = initial.clone();
    changed.target.object_key.push('x');
    assert!(changed.originals().is_err());
    let mut changed = initial;
    let (_, mut f) = changed.originals().unwrap();
    f.partition += 1;
    changed.fragment = f.encode_to_vec();
    assert!(changed.originals().is_err());
}

fn fragment(start: i64, content: [u8; 32]) -> Issue {
    let mut task = issue();
    let (_, mut f) = task.originals().unwrap();
    f.first_offset = start;
    f.last_offset_exclusive = start + 2;
    f.relative_path = f.relative_path.replace(&hex(&[6; 32]), &hex(&content));
    f.content_sha256 = content.to_vec();
    task.target.content_sha256 = content;
    task.target.object_key = format!("t/{}", f.relative_path);
    task.fragment = f.encode_to_vec();
    task
}

#[test]
fn adjacent_event_fragments_share_task_budget_without_reopening_each_other() {
    let first = issue();
    let second = fragment(2, [9; 32]);
    assert_eq!(first.fingerprint(), second.fingerprint());
    assert_ne!(first.id(), second.id());
    let mut inventory = Inventory::default();
    inventory.include(&second).unwrap();
    assert!(inventory.include(&fragment(1, [7; 32])).is_err());
    assert!(inventory.include(&fragment(0, [9; 32])).is_err());
    let mut larger = first.clone();
    larger.max_bytes *= 2;
    assert!(inventory.include(&larger).is_err());
    inventory.include(&first).unwrap();
    assert!(inventory.include(&fragment(4, [7; 32])).is_err());
}

#[test]
fn only_a_fragment_inside_the_original_dispatch_survives_recovery() {
    let original = issue();
    let (_, part) = original.originals().unwrap();
    let mut task = dispatch::Dispatch {
        tenant: original.tenant.clone(),
        principal: original.principal.clone(),
        stream: original.stream.clone(),
        target: "lake.db.events".into(),
        table_id: original.table_id.clone(),
        store: original.store.clone(),
        catalog_incarnation: "lake-inc".into(),
        provider: part.source_provider.clone(),
        incarnation: part.source_incarnation.clone(),
        topic: part.topic.clone(),
        allocation: part.allocation_id.clone(),
        checkpoint: original.checkpoint,
        epoch: original.epoch,
        term: original.term,
        maximum: original.max_bytes,
        revision: original.catalog_revision,
        version: 2,
        partition: part.partition as u32,
        start: part.first_offset as u64,
        end: part.last_offset_exclusive as u64,
        membership: original.membership,
        manifest: original.manifest,
        scope: original.target.scope_sha256,
        seal: original.seal.clone(),
    };
    task.owns(&original).unwrap();
    let cell = SourceCell::EventDispatch(Box::new(task.clone()));
    let encoded = cell.encode(13).unwrap();
    assert_eq!(SourceCell::decode(&encoded).unwrap(), (13, cell));
    let mut action = Command {
        certificate: [1; 32],
        enrollment: 1,
        actor: "c".into(),
        incarnation: "i".into(),
        fingerprint: original.fingerprint(),
        template_sha256: task.commitment().unwrap(),
        action: Action::Admit(Box::new(task.clone())),
    };
    action.operation_id().unwrap();
    task.start += 1;
    assert!(task.owns(&original).is_err());
    action.action = Action::Admit(Box::new(task));
    assert!(action.operation_id().is_err());
}

#[test]
fn native_publication_consumes_one_verified_version_and_joins_the_exact_worker() {
    let issue = issue();
    let original = ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: issue.target.scope_sha256,
        object_key: issue.target.object_key.clone(),
        size_bytes: issue.target.size_bytes,
        content_sha256: issue.target.content_sha256,
        version_id: "v1".into(),
    };
    let permit = Permit {
        issuer: publication::Issuer {
            worker: crate::worker::WorkerIdentity {
                worker_id: "publisher".into(),
                admission_domain_id:"12345678-1234-4234-9234-123456789abc".into(),
                incarnation_id:"12345678-1234-4234-9234-123456789abd".into(),
            },
            request: [7;32],
        },
        commit: [8;32],
        stage: [9;32],
        deadline_ms: 123456,
    };
    let mut command = Command {
        certificate: [1;32], enrollment: 1, actor: "c".into(), incarnation:"i".into(),
        fingerprint: issue.fingerprint(), template_sha256: issue.template().unwrap(),
        action: Action::Publish(Box::new(permit.clone())),
    };
    let mut initial = Slot {issue, phase:Phase::Acknowledged(original.clone())};
    assert!(command.apply(Some(&initial)).is_err());
    initial.phase = Phase::Verified(original);
    let pending = command.apply(Some(&initial)).unwrap();
    let stored = SourceCell::EventSlot(Box::new(pending.clone())).encode(10).unwrap();
    let (_,SourceCell::EventSlot(current))=SourceCell::decode(&stored).unwrap() else {panic!()};
    assert_eq!(pending,*current);
    assert!(command.apply(Some(&current)).is_err());
    let terminal = ResultVersion {permit,version:3,epoch:4,inserted:2};
    for field in 0..4 {
        let mut invalid=terminal.clone();
        match field {
            0=>invalid.permit.issuer.request=[6;32],
            1=>invalid.permit.issuer.worker.incarnation_id="12345678-1234-4234-9234-123456789abe".into(),
            2=>invalid.permit.commit=[5;32],
            _=>invalid.inserted=3,
        }
        command.action = Action::Terminal(Box::new(invalid));
        assert!(command.apply(Some(&current)).is_err());
    }
    command.action = Action::Terminal(Box::new(terminal.clone()));
    let settled = command.apply(Some(&current)).unwrap();
    let stored = SourceCell::EventSlot(Box::new(settled.clone())).encode(11).unwrap();
    let (_,SourceCell::EventSlot(restored))=SourceCell::decode(&stored).unwrap() else {panic!()};
    assert_eq!(settled,*restored);
    command.action=Action::Publish(Box::new(terminal.permit));
    assert!(command.apply(Some(&restored)).is_err());
}
