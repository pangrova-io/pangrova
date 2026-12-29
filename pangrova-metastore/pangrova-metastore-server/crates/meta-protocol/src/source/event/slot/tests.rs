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
