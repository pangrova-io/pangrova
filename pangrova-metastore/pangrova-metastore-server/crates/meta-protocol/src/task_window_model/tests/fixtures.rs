//! Consistent routes, fences and persisted window records for protocol tests.
use super::super::{
    TaskWindowAction, TaskWindowAttempt, TaskWindowAttemptState, TaskWindowCoverage,
    TaskWindowDispatch, TaskWindowIdentity, TaskWindowIntent, TaskWindowOwnerFence,
    TaskWindowQuotaEnvelope, TaskWindowRoot, TaskWindowRosterRoot, TaskWindowScopeFence,
    TaskWindowSinkContract, TaskWindowSlot, TaskWindowState,
};
use crate::codec::InstantValue;
use crate::command_model::MetaScopeRoute;
use crate::coordinator_model::{CoordinatorFence, CoordinatorIdentity};
use crate::immutable_root_ref::{ImmutableObjectRef, ObjectProvider};
use crate::root_directory_model::EXECUTION_OWNER_SCOPE;

pub(super) fn instant(second: i64) -> InstantValue {
    InstantValue {
        epoch_second: second,
        nano: 0,
    }
}
pub(super) fn route() -> MetaScopeRoute {
    MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"root".to_vec(),
        scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 7,
        authority_epoch: 2,
    }
}
pub(super) fn owner_fence() -> TaskWindowOwnerFence {
    TaskWindowOwnerFence {
        execution_id: "execution-a".into(),
        owner_id: "coordinator-a".into(),
        owner_incarnation: "coord-inc".into(),
        fencing_token: 9,
    }
}
pub(super) fn manifest(key: &str) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [4; 32],
        object_key: key.into(),
        version_id: "v1".into(),
        size_bytes: 64,
        content_sha256: [5; 32],
    }
}
pub(super) fn identity() -> TaskWindowIdentity {
    TaskWindowIdentity {
        execution_id: "execution-a".into(),
        window_id: b"window-a".to_vec(),
        attempt_number: 2,
    }
}
pub(super) fn coordinator() -> CoordinatorFence {
    CoordinatorFence {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-a".into(),
            incarnation: "coord-inc".into(),
        },
        generation: 1,
        token: 3,
    }
}
pub(super) fn open_intent(op: &[u8]) -> TaskWindowIntent {
    TaskWindowIntent {
        operation_id: op.to_vec(),
        identity: identity(),
        owner: coordinator(),
        absolute_deadline: instant(100),
        action: TaskWindowAction::Open {
            owner_fence: owner_fence(),
            scope_fence: TaskWindowScopeFence::from_route(&route()).unwrap(),
            reserved_credits: 8,
            slot_count: 4,
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            roster_manifest: manifest("task-window/roster"),
            expected_slots: 4,
            expires_at: instant(60),
        },
    }
}
pub(super) fn root() -> TaskWindowRoot {
    let roster = TaskWindowRosterRoot {
        plan_roster_sha256: [1; 32],
        participant_set_sha256: [2; 32],
        manifest: manifest("task-window/roster"),
        expected_slots: 4,
    };
    let quota = TaskWindowQuotaEnvelope {
        reserved_credits: 8,
        slot_count: 4,
        scope_fence: TaskWindowScopeFence::from_route(&route()).unwrap(),
    };
    TaskWindowRoot {
        identity: identity(),
        owner_fence: owner_fence(),
        quota,
        roster,
        expiry: instant(60),
        state: TaskWindowState::Open,
        coverage: TaskWindowCoverage::EMPTY,
        confirmed_frontier: 0,
        slots_reserved: 0,
        credits_used: 0,
        released: false,
        opened_revision: 3,
    }
}
pub(super) fn attempt(number: u32, id: u8, cost: u64) -> TaskWindowAttempt {
    TaskWindowAttempt {
        attempt_number: number,
        attempt_id: [id; 16],
        credit_cost: cost,
        state: TaskWindowAttemptState::Reserved,
        credit_released: false,
        supersedes: if number == 1 {
            None
        } else {
            Some((number - 1, [id - 1; 16]))
        },
        dispatch: None,
        terminal: None,
    }
}
pub(super) fn dispatched(mut value: TaskWindowAttempt) -> TaskWindowAttempt {
    let task_id = "task-0";
    value.state = TaskWindowAttemptState::Dispatched;
    value.dispatch = Some(TaskWindowDispatch {
        worker_incarnation_sha256: [7; 32],
        task_id: task_id.into(),
        plan_roster_sha256: [1; 32],
        request_checksum: [8; 32],
    });
    value
}
pub(super) fn slot() -> TaskWindowSlot {
    TaskWindowSlot {
        identity: identity(),
        slot_index: 0,
        task_id: "task-0".into(),
        sink: TaskWindowSinkContract::ExternalWrites,
        roster_entry_sha256: [3; 32],
        attempts: vec![attempt(1, 1, 1)],
    }
}
