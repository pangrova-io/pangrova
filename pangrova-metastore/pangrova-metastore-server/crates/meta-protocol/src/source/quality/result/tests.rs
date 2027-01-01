// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{
    object::ObjectProvider,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        publication::{SourceAuthorityCommand, SourceIntent},
        quality::QualityCell,
    },
    storage::PersistedLogId,
};

fn original() -> QualityResultIntent {
    let request = QualityResultRequest {
        write_gate: None,
        scheduled_issuer: None,
        owner: DdlExecutionOwner {
            execution_id: "run".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "process".into(),
            fence: 3,
            coordinator_certificate_sha256: [1; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [2; 32],
        principal: "alice".into(),
        authorization_revision: 5,
        rule_revision: 7,
        rule_ids: vec![4, 7],
        target: QualityTarget {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "deployment".into(),
            schema: "raw".into(),
            table: "orders".into(),
            table_uuid: [3; 16],
        },
    };
    let event = request.event_sha256().unwrap();
    let target = ImmutableObjectTarget {
        provider: ObjectProvider::S3,
        scope_sha256: [4; 32],
        object_key: format!(
            "root/governance/quality/{}/{}.bin",
            hex(&event),
            hex(&[5; 32])
        ),
        size_bytes: 2048,
        content_sha256: [5; 32],
    };
    QualityResultIntent {
        request,
        draft: QualityResultDraft {
            target,
            source_sha256: [6; 32],
            provider_certificate_sha256: [7; 32],
            provider_enrollment_revision: 4,
        },
        action: QualityResultAction::Reserve,
    }
}
fn cut(index: u64) -> PersistedLogId {
    PersistedLogId {
        term: 1,
        node_id: 2,
        index,
    }
}
fn instant(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
fn digest(i: &QualityResultIntent) -> Hash {
    SourceAuthorityCommand::intent_digest(
        SECURITY_SOURCE_PUBLICATION_SCOPE,
        &i.operation_id().unwrap(),
        instant(100),
        &SourceIntent::QualityResult(Box::new(i.clone())),
    )
    .unwrap()
}

#[test]
fn changed_original_cannot_claim_another_event_for_the_same_execution() {
    let i = original();
    let mut altered = i.clone();
    altered.draft.source_sha256[0] ^= 1;
    altered.draft.target.content_sha256[0] ^= 1;
    assert_eq!(i.operation_id(), altered.operation_id());
    assert_ne!(i.statement_sha256(), altered.statement_sha256());
    assert_ne!(digest(&i), digest(&altered));
    let mut changed = i.clone();
    changed.request.rule_ids[0] += 1;
    assert_ne!(i.operation_id(), changed.operation_id());
    let mut changed = i.clone();
    changed.request.target.tenant = "another".into();
    assert_ne!(i.operation_id(), changed.operation_id());
    let mut changed = i.clone();
    changed.request.owner.execution_id = "another".into();
    assert_ne!(i.operation_id(), changed.operation_id());
    let source = SourceIntent::QualityResult(Box::new(i));
    let body = source.encode_body().unwrap();
    assert_eq!(source, SourceIntent::decode_body(45, &body).unwrap());
    assert!(SourceIntent::decode_body(45, &body[..body.len() - 1]).is_err());
    assert!(SourceAuthorityCommand::intent_digest(
        SECURITY_SOURCE_PUBLICATION_SCOPE,
        &[77; 32],
        instant(100),
        &source
    )
    .is_err());
}

#[test]
fn dedicated_provider_scope_key_size_and_exact_custody_are_mandatory() {
    let mut i = original();
    let mut policy = FrameProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [4; 32],
        key_prefix: "root".into(),
        purpose_mask: 63,
    };
    assert!(i.draft.require_policy(&i.request, &policy).is_err());
    policy.purpose_mask |= RESULT_PURPOSE;
    i.draft.require_policy(&i.request, &policy).unwrap();
    policy.scope_sha256[0] ^= 1;
    assert!(i.draft.require_policy(&i.request, &policy).is_err());
    policy.scope_sha256[0] ^= 1;
    i.draft.target.object_key.push('x');
    assert!(i.draft.require_policy(&i.request, &policy).is_err());
    i.draft.target.object_key.pop();
    i.draft.target.size_bytes = MAX_QUALITY_RESULT_BYTES as i64;
    i.statement_sha256().unwrap();
    i.draft.target.size_bytes += 1;
    assert!(i.statement_sha256().is_err());
    i.draft.target.size_bytes = 1;
    i.draft.provider_certificate_sha256 = i.request.owner.coordinator_certificate_sha256;
    assert!(i.statement_sha256().is_err());
}

#[test]
fn pending_and_committed_events_recheck_start_digest_physical_cuts_and_version() {
    use QualityResultAction::*;
    let i = original();
    let reserved = QualityEvent::reserve(&i, cut(8)).unwrap();
    let advance = |e: &QualityEvent, a, index| {
        let next = e.intent(a);
        e.advance(&next, digest(&next), instant(100), instant(91), cut(index))
    };
    let started = advance(&reserved, Start, 9).unwrap();
    assert!(advance(&started, Start, 10).is_err());
    assert!(advance(&reserved, Start, 8).is_err());
    let mut corrupt = started.clone();
    corrupt.start_deadline = Some(instant(99));
    assert!(QualityCell::Result(Box::new(corrupt)).encode(9).is_err());
    let target = &i.draft.target;
    let proof = QualityResultProof {
        start_sha256: digest(&started.intent(Start)),
        revision: ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            size_bytes: target.size_bytes,
            content_sha256: target.content_sha256,
            version_id: "v1".into(),
        },
    };
    let ack = advance(&started, Ack(proof.clone()), 10).unwrap();
    assert!(advance(&ack, Commit(proof.clone()), 11).is_err());
    let verified = advance(&ack, Verify(proof.clone()), 11).unwrap();
    let mut forged = proof.clone();
    forged.revision.version_id = "v2".into();
    assert!(advance(&verified, Commit(forged), 12).is_err());
    let committed = advance(&verified, Commit(proof.clone()), 12).unwrap();
    assert!(advance(&committed, Commit(proof), 13).is_err());
    for event in [reserved, started, ack, verified, committed] {
        let revision = event.current().index;
        assert!(event.require_at(cut(revision - 1)).is_err());
        let index = event.index();
        let cell = QualityCell::Result(Box::new(event));
        assert_ne!(cell.key(1), index.key(1));
        for original in [cell, index] {
            let mut bytes = original.encode(revision).unwrap();
            assert_eq!(QualityCell::decode(&bytes).unwrap(), (revision, original));
            bytes.push(0);
            assert!(QualityCell::decode(&bytes).is_err());
        }
    }
}

#[test]
fn manual_run_has_one_event_and_distinct_phase_operations() {
    let mut i = original();
    assert_eq!(
        hex(&i.request.event_sha256().unwrap()),
        "9a6aabafbd014ca0b747a268d13f337207cb07c6b7850550a6f30aef880c4fa1"
    );
    for (action, op, expected) in [
        (
            QualityResultAction::Reserve,
            "dd6ec30fa0fa8dc928ddcf3ae48746655cae45f25a6be9214d4d8847929fcc87",
            "615c6e1dc76da3caf5a3a481235cb221a1fc065516c8965e97dfbdd34d01b8ee",
        ),
        (
            QualityResultAction::Start,
            "93e2f3ae5852bdc34ad6f3f02fb98145306665980ad316e87bee4121707a74a8",
            "72b1aaaea0763b7243a731a65014ca0c520de8185e9ea53e7696ce82c321d178",
        ),
    ] {
        i.action = action;
        assert_eq!(hex(&i.operation_id().unwrap().try_into().unwrap()), op);
        assert_eq!(
            hex(&i.statement_sha256().unwrap()),
            "5bac6aac4c9d12ac449a6a26e0ac2d00df326f1ad69c7de49a4a41df0b64e8aa"
        );
        assert_eq!(hex(&digest(&i)), expected);
    }
}

#[test]
fn run_requires_a_complete_bounded_increasing_set_of_prior_rule_ids() {
    let mut i = original();
    for ids in [
        vec![],
        vec![0],
        vec![4, 4],
        vec![7, 4],
        vec![4, 8],
        vec![u64::MAX],
    ] {
        i.request.rule_ids = ids;
        assert!(i.request.event_sha256().is_err());
        assert!(i.statement_sha256().is_err());
    }
    i.request.rule_revision = 65;
    i.request.rule_ids = (1..=64).collect();
    let full = i.request.event_sha256().unwrap();
    i.request.rule_revision = 64;
    assert_ne!(i.request.event_sha256().unwrap(), full);
    i.request.rule_revision = 65;
    i.request.rule_ids.push(65);
    assert!(i.request.event_sha256().is_err());
}
