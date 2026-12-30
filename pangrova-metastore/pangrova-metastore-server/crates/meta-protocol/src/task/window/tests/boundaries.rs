//! Wire vectors and bounded history cases for command admission and snapshot recovery.
use super::super::{
    task_window_slot_key, TaskWindowAction, TaskWindowAttemptState, TaskWindowAttemptTerminal,
    TaskWindowCommand, TaskWindowCoverage, TaskWindowDrainState, TaskWindowInterval,
    TaskWindowOutcome, TaskWindowSinkContract, TaskWindowSlot, TaskWindowSnapshot,
};
use super::fixtures::{attempt, dispatched, instant, open_intent, owner_fence, root, route, slot};
use crate::codec::CodecError;
use meta_common::digest::sha256;
use meta_common::hex::encode_lower;

#[test]
fn slot_key_and_replacement_digest_match_the_v1_wire() {
    let mut intent = open_intent(b"op-replace");
    intent.action = TaskWindowAction::Replace {
        owner_fence: owner_fence(),
        slot_index: 63,
        superseded_attempt_number: 1,
        superseded_attempt_id: [1; 16],
        new_attempt_number: 2,
        new_attempt_id: [2; 16],
        credit_cost: 3,
    };
    let key = task_window_slot_key(7, &intent.identity, 63).unwrap();
    assert_eq!(
        encode_lower(&key),
        concat!(
            "0100000000000000073e01001973797374656d2f657865637574696f6e2d6f776e65722f7631",
            "000b657865637574696f6e2d61000877696e646f772d61000000020000003f"
        )
    );
    let mut command =
        TaskWindowCommand::from_intent(&intent, route(), [6; 32], 1, instant(20), 1, None).unwrap();
    assert_eq!(command.canonical_intent.len(), 193);
    assert_eq!(
        encode_lower(&command.intent_sha256),
        "ea6a5a456246d842d93e54ae57245c21c05782e6a90d7fea53fede6fb94f0635"
    );
    assert_eq!(intent.digest().unwrap(), command.intent_sha256);
    let payload = command.encode_payload(32768).unwrap();
    let decoded = TaskWindowCommand::decode_payload(&payload, 1, 32768).unwrap();
    assert_eq!(decoded.intent().unwrap(), intent);
    assert_eq!(decoded, command);
    // A digest that matches a noncanonical body must never authorize framing.
    command.canonical_intent.push(0);
    let mut input = b"PANGROVA-META-TASK-WINDOW-INTENT-V1\0".to_vec();
    input.extend_from_slice(&command.canonical_intent);
    command.intent_sha256 = sha256(&input);
    assert_eq!(command.encode_payload(32768), Err(CodecError::NonCanonical));
}

#[test]
fn full_width_coverage_and_slot_identity_are_independent() {
    let full = TaskWindowInterval { start: 0, end: 63 };
    let coverage = TaskWindowCoverage::from_intervals(&[full]).unwrap();
    assert_eq!(coverage.bits, u64::MAX);
    assert_eq!(coverage.frontier(64), 64);
    assert_eq!(coverage.intervals(64).unwrap(), vec![full]);
    assert!(coverage.is_complete(64));
    assert!(!coverage.is_complete(63));
    for invalid in [0, 65, u32::MAX] {
        assert_eq!(coverage.validate(invalid), Err(CodecError::Bounds));
        assert_eq!(coverage.frontier(invalid), 0);
        assert!(!coverage.is_complete(invalid));
        assert!(!TaskWindowCoverage::EMPTY.is_complete(invalid));
    }

    let mut window = root();
    window.quota.slot_count = 64;
    window.roster.expected_slots = 64;
    window.slots_reserved = 2;
    window.credits_used = 2;
    let last = TaskWindowSlot {
        slot_index: 63,
        task_id: "task-63".into(),
        ..slot()
    };
    let mut snapshot = TaskWindowSnapshot {
        root: window,
        slots: vec![last.clone(), slot()],
        root_revision: 3,
    };
    snapshot.validate().unwrap();
    snapshot.slots[1] = last;
    assert_eq!(snapshot.validate(), Err(CodecError::Inconsistent));
    snapshot.slots[1] = slot();
    snapshot.slots[1].identity.window_id = b"another-window".to_vec();
    assert_eq!(snapshot.validate(), Err(CodecError::Inconsistent));
}

#[test]
fn each_dispatch_must_match_the_window_plan_even_after_replacement() {
    let mut history = slot();
    history.sink = TaskWindowSinkContract::PureIdempotent;
    let mut first = dispatched(attempt(1, 1, 2));
    first.state = TaskWindowAttemptState::Superseded;
    history.attempts = vec![first, dispatched(attempt(2, 2, 1))];
    let mut window = root();
    window.slots_reserved = 1;
    window.credits_used = 3;
    window
        .validate_with_slots(std::slice::from_ref(&history))
        .unwrap();
    for index in 0..history.attempts.len() {
        let mut other = history.clone();
        other.attempts[index]
            .dispatch
            .as_mut()
            .unwrap()
            .plan_roster_sha256 = [9; 32];
        let (_, restored) = TaskWindowSlot::decode(&other.encode(4).unwrap()).unwrap();
        assert_eq!(
            window.validate_with_slots(&[restored]),
            Err(CodecError::Inconsistent)
        );
    }
}

#[test]
fn superseded_dispatch_is_charged_until_drain_is_proven() {
    let mut history = slot();
    history.sink = TaskWindowSinkContract::PureIdempotent;
    let mut pending = dispatched(attempt(1, 1, 2));
    pending.state = TaskWindowAttemptState::Superseded;
    history.attempts = vec![pending, attempt(2, 2, 1)];
    let mut window = root();
    window.slots_reserved = 1;
    window.credits_used = 3;
    window
        .validate_with_slots(std::slice::from_ref(&history))
        .unwrap();
    window.credits_used = 1;
    assert_eq!(
        window.validate_with_slots(std::slice::from_ref(&history)),
        Err(CodecError::Inconsistent)
    );
    history.attempts[0].credit_released = true;
    assert_eq!(history.validate(), Err(CodecError::Inconsistent));
    history.attempts[0].terminal = Some(TaskWindowAttemptTerminal {
        outcome: TaskWindowOutcome::Cancelled,
        drain_state: TaskWindowDrainState::Drained,
        winning_attempt_number: None,
        coverage: TaskWindowCoverage::EMPTY,
        output_manifest: None,
        report_sha256: [0; 32],
        native_fragment_sha256: None,
    });
    let encoded = history.encode(4).unwrap();
    let (_, restored) = TaskWindowSlot::decode(&encoded).unwrap();
    window.validate_with_slots(&[restored]).unwrap();
}

#[test]
fn attempt_history_rejects_nonadjacent_duplicate_ids_at_the_limit() {
    let mut history = slot();
    for number in 2..=4 {
        let prior = history.attempts.last_mut().unwrap();
        prior.state = TaskWindowAttemptState::Superseded;
        prior.credit_released = true;
        history.attempts.push(attempt(number, number as u8, 1));
    }
    history.validate().unwrap();
    history.attempts[3].attempt_id = [1; 16];
    assert_eq!(history.validate(), Err(CodecError::Inconsistent));
    history.attempts[3].attempt_id = [4; 16];
    history.attempts.push(attempt(5, 5, 1));
    assert_eq!(history.validate(), Err(CodecError::Bounds));
}

#[test]
fn close_empty_commitment_and_receipt_bind_only_the_exact_opening() {
    use super::{TaskWindowIntent, TaskWindowReceipt, TaskWindowReceiptOutcome, TaskWindowState};
    let mut intent = open_intent(b"op-empty");
    let close = |opened_revision| TaskWindowAction::CloseEmpty {
        owner_fence: owner_fence(),
        opened_revision,
    };
    intent.action = close(0);
    assert_eq!(intent.encode_body(), Err(CodecError::Bounds));
    intent.action = close(21);
    let body = intent.encode_body().unwrap();
    assert_eq!(body.len(), 147);
    assert_eq!(
        encode_lower(&intent.digest().unwrap()),
        "73a8c86d78a3d8233cd485d01954684d966ebe132168e53742489989e33517d8"
    );
    assert_eq!(TaskWindowIntent::decode_body(&body).unwrap(), intent);
    assert!(TaskWindowIntent::decode_body(&body[..body.len() - 1]).is_err());
    let receipt = TaskWindowReceipt {
        operation_id: intent.operation_id.clone(),
        intent_sha256: intent.digest().unwrap(),
        absolute_deadline: intent.absolute_deadline,
        applied_revision: 23,
        owner: intent.owner.clone(),
        identity: intent.identity.clone(),
        state: TaskWindowState::Cancelled,
        coverage: TaskWindowCoverage::EMPTY,
        confirmed_frontier: 0,
        released: true,
        credits_used: 0,
        slots_reserved: 0,
        outcome: TaskWindowReceiptOutcome::ClosedEmpty {
            owner_fence: owner_fence(),
            opened_revision: 21,
        },
    };
    let bytes = receipt.encode(4096).unwrap();
    assert_eq!(TaskWindowReceipt::decode(&bytes, 4096).unwrap(), receipt);
    receipt.require_replay(&intent).unwrap();
    for malformed in [
        TaskWindowReceipt {
            released: false,
            ..receipt.clone()
        },
        TaskWindowReceipt {
            applied_revision: 21,
            ..receipt.clone()
        },
        TaskWindowReceipt {
            credits_used: 1,
            ..receipt.clone()
        },
        TaskWindowReceipt {
            slots_reserved: 1,
            ..receipt.clone()
        },
        TaskWindowReceipt {
            confirmed_frontier: 1,
            ..receipt.clone()
        },
        TaskWindowReceipt {
            coverage: TaskWindowCoverage { bits: 1 },
            ..receipt.clone()
        },
        TaskWindowReceipt {
            state: TaskWindowState::Complete,
            ..receipt.clone()
        },
    ] {
        assert!(malformed.encode(4096).is_err());
    }
    intent.action = close(22);
    let mismatched = TaskWindowReceipt {
        intent_sha256: intent.digest().unwrap(),
        ..receipt
    };
    assert!(mismatched.require_replay(&intent).is_err());
}
