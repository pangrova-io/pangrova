// SPDX-License-Identifier: Apache-2.0
//! PPC2 contains every original zero-output task, never an invented empty snapshot or an SDK object.
use crate::source::publication::DdlExecutionOwner;
use crate::source::task::frames::{encode_task_admission_seal, TaskAdmissionSealRequest};
use prost::Message;
use std::collections::BTreeSet;

fn frame<'a>(bytes: &mut &'a [u8], max: usize) -> Option<&'a [u8]> {
    let size = u32::from_be_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    if size == 0 || size > max {
        return None;
    }
    let selected = bytes.get(4..4 + size)?;
    *bytes = bytes.get(4 + size..)?;
    Some(selected)
}

/// Strict, bounded original empty acknowledgements; compare the canonical task seals to the SAME admitted execution.
pub fn cohort(bytes: &[u8], parent: &[u8; 16], owner: &DdlExecutionOwner) -> bool {
    fn verify(bytes: &[u8], parent: &[u8; 16], owner: &DdlExecutionOwner) -> Option<()> {
        if bytes.len() > 65_536 + 256 {
            return None;
        }
        let (count, mut remaining) = bytes.strip_prefix(b"PPC2")?.split_first()?;
        if !(2..=16).contains(count) {
            return None;
        }
        let mut tasks = BTreeSet::new();
        let mut partitions = BTreeSet::new();
        let mut previous: Option<&[u8]> = None;
        let mut layout: Option<&[u8]> = None;
        for _ in 0..*count {
            let mut raw = frame(&mut remaining, 65_536 + 256)?.strip_prefix(b"PPE1")?;
            let original = frame(&mut raw, 65_536)?;
            let seal = TaskAdmissionSealRequest::decode(original).ok()?;
            if encode_task_admission_seal(&seal) != original
                || seal.protocol.as_ref()?.major != 2
                || seal.deadline_epoch_ms == 0
            {
                return None;
            }
            let attempt = seal.attempt?;
            let checksum = seal.canonical_request_checksum?;
            let worker = attempt.worker_execution_identity?;
            let execution = attempt.execution_owner?;
            if checksum.algorithm != 1
                || checksum.digest.len() != 32
                || worker.admission_domain_id.is_empty()
                || worker.incarnation_id.is_empty()
                || attempt.query_or_job_id != owner.execution_id
                || attempt.task_id.is_empty()
                || attempt.stage_id < 0
                || attempt.partition_id < 0
                || execution.owner_id != owner.owner_id
                || execution.owner_incarnation != owner.owner_incarnation
                || i64::try_from(execution.fencing_token).ok()? != owner.fence
                || !tasks.insert(attempt.task_id)
                || !partitions.insert((attempt.stage_id, attempt.partition_id))
            {
                return None;
            }
            let allocation = raw.get(..32)?;
            if previous.is_some_and(|last| last >= allocation) {
                return None;
            }
            previous = Some(allocation);
            raw = raw.get(32..)?.strip_prefix(parent)?;
            let _prefix = frame(&mut raw, 128)?;
            // A non-APPEND fixed mode is exclusive, so it cannot participate in a cohort.
            if !(raw == [0] || raw.len() == 41 && raw[0] == 1)
                || layout.is_some_and(|first| first != raw)
            {
                return None;
            }
            layout = Some(raw);
        }
        remaining.is_empty().then_some(())
    }
    verify(bytes, parent, owner).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_capability::original_v2::pangrova::protocol::v2::{
        Checksum, ExecutionOwnerIdentity, ProtocolVersion, TaskAttemptId, WorkerExecutionIdentity,
    };

    fn owner() -> DdlExecutionOwner {
        DdlExecutionOwner {
            execution_id: "query".into(),
            owner_id: "issuer".into(),
            owner_incarnation: "one".into(),
            fence: 7,
            coordinator_certificate_sha256: [1; 32],
            coordinator_enrollment_revision: 1,
        }
    }

    fn original(
        allocation: u8,
        partition: i32,
        task: &str,
        fence: u64,
        parent: &[u8; 16],
        mode: u8,
    ) -> Vec<u8> {
        let seal = TaskAdmissionSealRequest {
            protocol: Some(ProtocolVersion {
                major: 2,
                ..Default::default()
            }),
            attempt: Some(TaskAttemptId {
                query_or_job_id: "query".into(),
                task_id: task.into(),
                partition_id: partition,
                execution_owner: Some(ExecutionOwnerIdentity {
                    owner_id: "issuer".into(),
                    owner_incarnation: "one".into(),
                    fencing_token: fence,
                }),
                worker_execution_identity: Some(WorkerExecutionIdentity {
                    admission_domain_id: "worker".into(),
                    incarnation_id: "process".into(),
                }),
                ..Default::default()
            }),
            canonical_request_checksum: Some(Checksum {
                algorithm: 1,
                digest: vec![allocation; 32],
            }),
            deadline_epoch_ms: 17,
        };
        let seal = encode_task_admission_seal(&seal);
        let mut bytes = b"PPE1".to_vec();
        bytes.extend((seal.len() as u32).to_be_bytes());
        bytes.extend(seal);
        bytes.extend([allocation; 32]);
        bytes.extend(parent);
        let prefix = b"data-pg-00000000-0000-0000-0000-000000000007-";
        bytes.extend((prefix.len() as u32).to_be_bytes());
        bytes.extend(prefix);
        bytes.push(mode);
        if mode != 0 {
            bytes.extend([9; 32]);
            bytes.extend(2u32.to_be_bytes());
            bytes.extend(2u32.to_be_bytes());
        }
        bytes
    }

    fn set(items: &[&[u8]]) -> Vec<u8> {
        let mut bytes = b"PPC2".to_vec();
        bytes.push(items.len() as u8);
        for item in items {
            bytes.extend((item.len() as u32).to_be_bytes());
            bytes.extend(*item);
        }
        bytes
    }

    #[test]
    fn original_empty_roster_requires_distinct_confirmed_tasks_in_canonical_order() {
        let parent = [3; 16];
        let owner = owner();
        let first = original(1, 0, "a", 7, &parent, 0);
        let second = original(2, 1, "b", 7, &parent, 0);
        assert!(cohort(&set(&[&first, &second]), &parent, &owner));
        assert!(!cohort(&set(&[&second, &first]), &parent, &owner));
        assert!(!cohort(&set(&[&first, &first]), &parent, &owner));
        for invalid in [
            original(2, 0, "b", 7, &parent, 0),
            original(2, 1, "a", 7, &parent, 0),
            original(2, 1, "b", 6, &parent, 0),
            original(2, 1, "b", 7, &[4; 16], 0),
            original(2, 1, "b", 7, &parent, 1),
        ] {
            assert!(!cohort(&set(&[&first, &invalid]), &parent, &owner));
        }
        let fixed = original(1, 0, "a", 7, &parent, 1);
        let other = original(2, 1, "b", 7, &parent, 1);
        assert!(cohort(&set(&[&fixed, &other]), &parent, &owner));
        assert!(!cohort(
            &set(&[
                &original(1, 0, "a", 7, &parent, 2),
                &original(2, 1, "b", 7, &parent, 2)
            ]),
            &parent,
            &owner
        ));
        let mut extra = set(&[&first, &second]);
        extra.push(0);
        assert!(!cohort(&extra, &parent, &owner));
    }
}
