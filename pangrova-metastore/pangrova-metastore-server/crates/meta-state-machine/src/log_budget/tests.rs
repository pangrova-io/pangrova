use super::*;
use meta_protocol::command::InstantValue;
use meta_protocol::receipt::archive::{
    control::ArchiveAction,
    index::coverage::extension::{ExtensionAdmission, ExtensionPhase},
    transfer::ProviderIdentity,
};
use meta_protocol::storage::PersistedLogId;

fn log(index: u64) -> PersistedLogId {
    PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    }
}

fn provider() -> ProviderIdentity {
    ProviderIdentity {
        certificate_sha256: [1; 32],
        enrollment_revision: 1,
        enrollment_sha256: [2; 32],
        process_sha256: [3; 32],
    }
}

#[test]
fn coverage_extension_slot_windows_match_the_bounded_phase_contract() {
    assert_eq!(coverage::slot_remaining(&ExtensionPhase::Sufficient), 0);
    assert_eq!(coverage::slot_remaining(&ExtensionPhase::Reserved), 3);
    assert_eq!(
        coverage::slot_remaining(&ExtensionPhase::Started {
            at: log(2),
            deadline: InstantValue {
                epoch_second: 10,
                nano: 0,
            },
        }),
        2
    );
    assert_eq!(
        coverage::slot_remaining(&ExtensionPhase::Admitted(ExtensionAdmission {
            started: log(2),
            admitted: log(3),
            deadline: InstantValue {
                epoch_second: 10,
                nano: 0,
            },
            provider: provider(),
            prior_progress_sha256: [4; 32],
            claim: [5; 32],
        })),
        1
    );
}

#[test]
fn receipt_core_distinguishes_transfer_steps_from_control_actions() {
    assert!(!ArchiveAction::AdvanceWatermark.is_receipt_transfer());
    assert!(!ArchiveAction::ClaimRecovery { sequence: 1 }.is_receipt_transfer());
    assert!(ArchiveAction::Start {
        sequence: 1,
        kind: meta_protocol::receipt::archive::transfer::SlotKind::Receipt,
        absolute_deadline: InstantValue {
            epoch_second: 10,
            nano: 0,
        },
    }
    .is_receipt_transfer());
}

#[test]
fn planner_exports_preserve_shared_reservation_fields() {
    let repair = RepairRoster {
        scopes: 2,
        voters: 3,
        pending_targets: 1,
    };
    assert_eq!(repair.scopes, 2);
    let plan = LogReservation {
        source: SourceReservation::Pending {
            remaining: 1,
            consumes_next: true,
            reserved_recovery: false,
            root_recovery_control: false,
        },
        coverage: Some(CoverageReserve {
            full_remaining: 8,
            window_remaining: 8,
            consumes: true,
            needs_intermediate: false,
            starting_next: false,
        }),
        receipt: None,
        repair: Some(repair),
    };
    assert_eq!(plan.repair.map(|r| r.voters), Some(3));
    assert_eq!(plan.coverage.as_ref().map(|c| c.full_remaining), Some(8));
    match plan.source {
        SourceReservation::Pending {
            remaining,
            consumes_next,
            ..
        } => {
            assert_eq!(remaining, 1);
            assert!(consumes_next);
        }
        _ => panic!("unexpected source reservation"),
    }
}
