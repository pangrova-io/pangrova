// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{
    coordinator::CoordinatorIdentity,
    receipt::archive::safety::{
        classify_terminal_receipt, within_terminal_watermark, TerminalReceiptClass,
    },
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE as SCOPE,
    source::publication::{
        hex, SourceAuthorityCommand, SourceAuthorityReceipt, SourceIntent, SourceOutcome,
    },
    state::OperationReceipt,
};

fn original() -> QualityAuditIntent {
    QualityAuditIntent {
        certificate_sha256: [1; 32],
        enrollment_revision: 3,
        holder: CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "one".into(),
                incarnation: "registration".into(),
            },
            generation: 7,
            token: 9,
        },
        epoch: 13,
        tenant: "tenant".into(),
        table_uuid: 0x0123456789abcdef0123456789abcdefu128.to_be_bytes(),
        rule_id: 5,
        scheduled_epoch_second: 9,
        report: 2,
    }
}

fn at(second: i64) -> InstantValue {
    InstantValue {
        epoch_second: second,
        nano: 0,
    }
}

#[test]
fn quality_audit_java_vector_binds_the_observer_and_cannot_override_the_occurrence_key() {
    let i = original();
    let id = i.operation_id();
    let digest = |op: &[u8], v: QualityAuditIntent| {
        SourceAuthorityCommand::intent_digest(
            SCOPE,
            op,
            at(100),
            &SourceIntent::QualityAudit(Box::new(v)),
        )
    };
    assert_eq!(
        hex(&id.clone().try_into().unwrap()),
        "d144e02c971a71b78d6bad2de168551e999050577ae4ca38e649a56fd70a5635"
    );
    assert_eq!(
        hex(&digest(&id, i.clone()).unwrap()),
        "5302828b8674c91f2453d1b5c465520046912b7de0e597b8d0edabee2699c882"
    );
    for axis in 0..8 {
        let mut changed = i.clone();
        match axis {
            0 => changed.tenant.push('x'),
            1 => changed.epoch += 1,
            2 => changed.rule_id += 1,
            3 => changed.scheduled_epoch_second += 1,
            4 => changed.certificate_sha256 = [0; 32],
            5 => changed.table_uuid = [0; 16],
            6 => changed.report = 4,
            _ => changed.holder.token = 0,
        }
        assert!(digest(&id, changed).is_err());
    }
}

#[test]
fn quality_audit_only_retires_after_original_deadline_and_never_admits_a_future_observation() {
    let i = original();
    let outcome = QualityAuditOutcome {
        occurrence_sha256: i.occurrence(),
        epoch: i.epoch,
        rule_id: i.rule_id,
        scheduled_epoch_second: i.scheduled_epoch_second,
        report: i.report,
        observed: QualityObservation::Pending,
        evidence_revision: 8,
        observed_at: at(10),
    };
    let receipt = SourceAuthorityReceipt {
        operation_id: i.operation_id(),
        intent_sha256: [7; 32],
        absolute_deadline: at(100),
        applied_revision: 9,
        outcome: SourceOutcome::QualityAudit(outcome.clone()),
    };
    let encoded = receipt.encode(4096).unwrap();
    assert_eq!(
        SourceAuthorityReceipt::decode(&encoded, 4096).unwrap(),
        receipt
    );
    let original = OperationReceipt::SourceAuthority(receipt);
    assert_eq!(
        classify_terminal_receipt(SCOPE, &original).unwrap(),
        TerminalReceiptClass::EligibleTerminal
    );
    assert!(!within_terminal_watermark(&original, 9, at(100)).unwrap());
    assert!(!within_terminal_watermark(&original, 8, at(101)).unwrap());
    assert!(within_terminal_watermark(&original, 9, at(101)).unwrap());
    for axis in 0..6 {
        let mut changed = outcome.clone();
        match axis {
            0 => changed.observed_at = at(8),
            1 => changed.observed_at = at(100),
            2 => changed.observed_at.nano = 1,
            3 => changed.evidence_revision = 9,
            4 => changed.evidence_revision = 4,
            _ => changed.report = 0,
        }
        assert!(changed.append(&mut vec![], 9, at(100)).is_err());
    }
}
