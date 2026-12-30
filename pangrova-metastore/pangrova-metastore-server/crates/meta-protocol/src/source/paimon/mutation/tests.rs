use super::*;
use crate::{
    object::{ImmutableObjectRef, ObjectProvider},
    source::task::frames::{encode_task_admission_seal, TaskAdmissionSealRequest},
};
use meta_capability::original_v2::pangrova::protocol::v2::{
    Checksum, CoverageReport, ExecutionOwnerIdentity, NativeTaskStats, ProtocolVersion,
    SourceSnapshotReport, TaskAttemptId, TaskReport, WorkerExecutionIdentity,
};
use prost::Message;

fn report() -> TaskReport {
    TaskReport {
        attempt: Some(TaskAttemptId {
            query_or_job_id: "original-sql".into(),
            task_id: "fixed-winner".into(),
            control_epoch: 3,
            plan_epoch: 1,
            fencing_token: 7,
            execution_owner: Some(ExecutionOwnerIdentity {
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fencing_token: 5,
            }),
            worker_execution_identity: Some(WorkerExecutionIdentity {
                admission_domain_id: "workers".into(),
                incarnation_id: "worker01".into(),
            }),
            ..Default::default()
        }),
        state: 4,
        report_origin: 1,
        execution_drain_state: 1,
        native_task_stats: Some(NativeTaskStats::default()),
        coverage: Some(CoverageReport {
            completion_state: 1,
            expected_work_units: 2,
            completed_work_units: 2,
            coverage_ratio: 1.0,
            source_snapshots: vec![SourceSnapshotReport {
                source_id: "lake.sales.orders".into(),
                snapshot_id: "3".into(),
                expected_work_units: 2,
                completed_work_units: 2,
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn frame32(out: &mut Vec<u8>, raw: &[u8]) {
    out.extend((raw.len() as u32).to_be_bytes());
    out.extend(raw);
}
fn fragment(report: &TaskReport) -> Vec<u8> {
    let seal = TaskAdmissionSealRequest {
        protocol: Some(ProtocolVersion {
            major: 2,
            ..Default::default()
        }),
        attempt: report.attempt.clone(),
        deadline_epoch_ms: 48,
        canonical_request_checksum: Some(Checksum {
            algorithm: 1,
            digest: vec![3; 32],
        }),
    };
    let mut raw = b"PPD1".to_vec();
    frame32(&mut raw, &encode_task_admission_seal(&seal));
    for s in [
        "05".repeat(32),
        "09".repeat(32),
        "data-pg-00000000-0000-0000-0000-000000000007-".to_string(),
    ] {
        frame32(&mut raw, s.as_bytes())
    }
    raw.extend(2u32.to_be_bytes());
    raw.extend(1u32.to_be_bytes());
    raw.extend(0u32.to_be_bytes());
    raw
}
fn proof(mut report: TaskReport, fragment: &[u8]) -> (Vec<u8>, ImmutableObjectRef) {
    report.output_manifest_checksum = Some(Checksum {
        algorithm: 1,
        digest: Sha256::digest(fragment).to_vec(),
    });
    let raw = report.encode_to_vec();
    let reference = ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [2; 32],
        object_key: "exact-report".into(),
        version_id: "original".into(),
        size_bytes: raw.len() as i64,
        content_sha256: Sha256::digest(&raw).into(),
    };
    let mut body = Vec::new();
    framed(&mut body, &raw).unwrap();
    framed(&mut body, fragment).unwrap();
    (body, reference)
}

#[test]
fn only_original_delete_native_report_elected_fragment_and_exact_parent_make_a_zero_effect() {
    let original = report();
    let fixed = fragment(&original);
    let binding = Binding {
        target: [4; 32],
        source: source("lake.sales.orders", "3",false,false).unwrap(),
        seed: [9; 32],
        groups: 2,oss:false,merge_actions:None,
    };
    let mut id = WINDOW.to_vec();
    id.extend(binding.suffix());
    assert!(id.len() <= 128);
    assert_eq!(Binding::parse(&id).unwrap(), Some(binding));
    let (bytes, reference) = proof(original.clone(), &fixed);
    let receipt = binding.report(&bytes, &reference).unwrap();
    assert_eq!(receipt, <Hash>::from(Sha256::digest(&fixed)));
    let mut zero = b"PDZ1".to_vec();
    zero.extend([2; 16]);
    zero.extend(&fixed);
    assert!(empty(&zero, [2; 16], receipt));
    assert!(!empty(&zero, [2; 16], [7; 32]));
    assert!(!empty(&zero, [1; 16], receipt));
    assert!(Binding {
        groups: 1,
        ..binding
    }
    .report(&bytes, &reference)
    .is_err());
    assert!(Binding {
        seed: [7; 32],
        ..binding
    }
    .report(&bytes, &reference)
    .is_err());
    let mut other = original.clone();
    other
        .attempt
        .as_mut()
        .unwrap()
        .execution_owner
        .as_mut()
        .unwrap()
        .owner_incarnation = "replacement".into();
    let (bad, object) = proof(other, &fixed);
    assert!(binding.report(&bad, &object).is_err());
    let mut other = original.clone();
    other.coverage.as_mut().unwrap().source_snapshots[0].snapshot_id = "4".into();
    let (bad, object) = proof(other, &fixed);
    assert!(binding.report(&bad, &object).is_err());
    let mut foreign = fixed.clone();
    foreign[..4].copy_from_slice(b"PPK1");
    let (bad, object) = proof(original.clone(), &foreign);
    assert!(binding.report(&bad, &object).is_err());
    let mut trailing = fixed;
    trailing.push(0);
    let (bad, object) = proof(original, &trailing);
    assert!(binding.report(&bad, &object).is_err());
    assert!(Binding::parse(&id[..id.len() - 1]).is_err());
}

#[test]
fn ordered_merge_binds_only_its_issued_sql_actions_and_original_ppm1() {
    let original=report();
    let mut fixed=fragment(&original);
    let delete=fixed.clone();
    fixed[..4].copy_from_slice(b"PPM1");
    let binding=Binding{target:[4;32],source:source("lake.sales.orders","3",true,false).unwrap(),
        seed:[9;32],groups:2,oss:false,merge_actions:Some(2)};
    let mut id=binding.window().to_vec();id.extend(binding.suffix());
    assert!(id.len()<=128);assert_eq!(Binding::parse(&id).unwrap(),Some(binding));
    assert_eq!(required_privileges(Some(2)).collect::<Vec<_>>(),["SELECT","ALTER","UPDATE"]);
    assert_eq!(required_privileges(Some(3)).collect::<Vec<_>>(),["SELECT","ALTER","INSERT","UPDATE"]);
    let (raw,obj)=proof(original.clone(),&fixed);
    let receipt=binding.report(&raw,&obj).unwrap();
    let (raw,obj)=proof(original,&delete);
    assert!(binding.report(&raw,&obj).is_err());
    let mut confusion=id;let n=confusion.len();confusion[n-2]=7;assert!(Binding::parse(&confusion).is_err());
    let mut zero=b"PMZ1".to_vec();zero.extend([2;16]);zero.extend(&fixed);
    assert!(empty(&zero,[2;16],receipt));
    zero[..4].copy_from_slice(b"PDZ1");assert!(!empty(&zero,[2;16],receipt));
}
