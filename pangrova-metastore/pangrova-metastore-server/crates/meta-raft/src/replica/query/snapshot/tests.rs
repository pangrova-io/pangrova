use super::require_journal_owner;
use meta_protocol::{command::AnchorReceipt, source::publication::DdlExecutionOwner};
use meta_protocol::{command::InstantValue, execution::owner::ExecutionTokenHighwater};

fn original() -> (DdlExecutionOwner, AnchorReceipt) {
    let anchor = AnchorReceipt {
        execution_id: "query-a".into(),
        owner_id: "coordinator-a".into(),
        owner_incarnation: "process-a".into(),
        fencing_token: 3,
        acquired_at: InstantValue {
            epoch_second: 1,
            nano: 0,
        },
        expires_at: InstantValue {
            epoch_second: 10,
            nano: 0,
        },
    };
    let owner = DdlExecutionOwner {
        execution_id: anchor.execution_id.clone(),
        owner_id: anchor.owner_id.clone(),
        owner_incarnation: anchor.owner_incarnation.clone(),
        fence: anchor.fencing_token,
        coordinator_certificate_sha256: [4; 32],
        coordinator_enrollment_revision: 1,
    };
    (owner, anchor)
}

#[test]
fn unfinished_journal_requires_the_original_process_and_fence() {
    let (owner, anchor) = original();
    require_journal_owner(&owner, &anchor, None, false).unwrap();
    let mut other = anchor.clone();
    other.owner_id = "coordinator-b".into();
    assert!(require_journal_owner(&owner, &other, None, false).is_err());
    other = anchor.clone();
    other.owner_incarnation = "process-b".into();
    assert!(require_journal_owner(&owner, &other, None, false).is_err());
    other = anchor;
    other.fencing_token += 1;
    let issued = ExecutionTokenHighwater {
        last_issued: other.fencing_token,
    };
    issued.require_issued(owner.fence).unwrap();
    issued.require_issued(other.fencing_token).unwrap();
    assert!(require_journal_owner(&owner, &other, None, false).is_err());
}

#[test]
fn terminal_journal_preserves_history_across_a_later_grant() {
    let (owner, mut current) = original();
    require_journal_owner(&owner, &current, None, true).unwrap();
    current.owner_id = "coordinator-b".into();
    current.owner_incarnation = "process-b".into();
    assert!(require_journal_owner(&owner, &current, None, true).is_err());
    current.fencing_token += 1;
    require_journal_owner(&owner, &current, None, true).unwrap();
    current.fencing_token = owner.fence - 1;
    assert!(require_journal_owner(&owner, &current, None, true).is_err());
}

#[test]
fn handoff_preserves_the_exited_work_of_the_original_journal_owner() {
    let (owner, mut current) = original();
    let mut work = meta_protocol::execution::owner::CoordinatorWork {
        token: owner.fence,
        incarnation_id: owner.owner_incarnation.clone(),
        domain_id: "12345678-1234-4234-9234-123456789abc".into(),
        exited: false,
    };
    require_journal_owner(&owner, &current, Some(&work), false).unwrap();
    current.fencing_token += 1;
    current.owner_id = "coordinator-b".into();
    current.owner_incarnation = "process-b".into();
    assert!(require_journal_owner(&owner, &current, Some(&work), true).is_err());
    work.exited = true;
    require_journal_owner(&owner, &current, Some(&work), true).unwrap();
    work.token -= 1;
    assert!(require_journal_owner(&owner, &current, Some(&work), true).is_err());
    work.token = owner.fence;
    work.incarnation_id = current.owner_incarnation.clone();
    assert!(require_journal_owner(&owner, &current, Some(&work), true).is_err());
}
