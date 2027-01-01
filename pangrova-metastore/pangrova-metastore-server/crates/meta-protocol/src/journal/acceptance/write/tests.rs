// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{
    coordinator::COORDINATOR_REGISTRY_SCOPE,
    managed::iceberg::{
        IcebergWritePermit, ManagedIcebergCatalogIntent, ManagedIcebergCatalogOutcome,
    },
    root::directory::{ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source::transport::SourceTransportActor,
};

fn sample() -> (
    QueryJournalRecord,
    SourceAuthorityCommand,
    SourceAuthorityReceipt,
) {
    let (value, _) = super::super::tests::ordinary();
    let record = fixture_committed_record(&value, 1024).unwrap();
    let (_, _, base, _) = super::super::tests::fixture();
    let route = |scope: &[u8]| MetaScopeRoute {
        scope_id: scope.to_vec(),
        ..base.clone()
    };
    let actor = SourceTransportActor {
        certificate_sha256: value.original_owner.coordinator_certificate_sha256,
        enrollment_revision: value.original_owner.coordinator_enrollment_revision,
        enrollment_sha256: [12; 32],
        permanent_process_sha256: [13; 32],
        root_route: route(ROOT_DIRECTORY_SCOPE),
        registry_route: route(COORDINATOR_REGISTRY_SCOPE),
    };
    let intent = ManagedIcebergCatalogIntent {
        coordinator_certificate_sha256: actor.certificate_sha256,
        tenant: value.subject.tenant,
        principal: value.subject.principal,
        catalog: "lake".into(),
        catalog_incarnation: "generation".into(),
        catalog_revision: 9,
        action: ManagedIcebergCatalogAction::CommitTable {
            namespace: "db".into(),
            table: "events".into(),
            table_uuid: [45; 16],
            expected_head_revision: 4,
            expected_metadata_location: "s3://bucket/old".into(),
            next_metadata_location: "s3://bucket/new".into(),
            format_version: 2,
            permit: Some(Box::new(IcebergWritePermit {
                generated: None,
                stream: None,
                native_preparation_sha256: None,
                owner: value.original_owner,
                acceptance_sha256: value.accepted.acceptance_sha256,
                authorization_revision: 2,
                commit_fingerprint: [29; 32],
                rule_revision: 0,
                proof: None,
            })),
        },
    };
    let mut cmd = SourceAuthorityCommand {
        transport_actor: actor,
        route: route(SECURITY_SOURCE_PUBLICATION_SCOPE),
        operation_id: vec![15; 32],
        absolute_deadline: InstantValue {
            epoch_second: 100,
            nano: 0,
        },
        intent: SourceIntent::ManagedIcebergCatalog(intent),
        intent_sha256: [0; 32],
        observed_at: InstantValue {
            epoch_second: 30,
            nano: 0,
        },
        activation_version: 1,
        archive_evidence: None,
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    cmd.validate().unwrap();
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        absolute_deadline: cmd.absolute_deadline,
        applied_revision: 42,
        outcome: SourceOutcome::ManagedIcebergCatalog(ManagedIcebergCatalogOutcome {
            action: 5,
            catalog: "lake".into(),
            namespace: "db".into(),
            table: "events".into(),
            table_uuid: [45; 16],
            namespace_revision: 3,
            head_revision: 5,
            metadata_location: "s3://bucket/new".into(),
        }),
    };
    (record, cmd, receipt)
}

fn id(index: u64) -> PersistedLogId {
    PersistedLogId {
        term: 2,
        node_id: 3,
        index,
    }
}

#[test]
fn committed_write_requires_the_original_receipt_after_restore() {
    let (record, cmd, receipt) = sample();
    assert!(record
        .bind_write_commit(&cmd, &receipt, id(42), 1024)
        .is_err());
    assert!(custody(record.clone(), [90; 32])
        .bind_write_commit(&cmd, &receipt, id(42), 1024)
        .is_err());
    let record = custody(record, cmd.intent_sha256);
    let committed = record
        .bind_write_commit(&cmd, &receipt, id(42), 1024)
        .unwrap();
    let bytes = committed.encode(42, 1024).unwrap();
    let (_, restored) = QueryJournalRecord::decode(&bytes, 1024).unwrap();
    assert_eq!(committed, restored);
    assert_eq!(record.accepted(), restored.accepted());
    assert_eq!(
        record.future_receipt_count(),
        restored.future_receipt_count()
    );
    assert!(!restored.permits_retirement());
    assert!(restored
        .bind_write_commit(&cmd, &receipt, id(42), 1024)
        .is_err());
    assert!(restored
        .require_at(PersistedLogId {
            node_id: 4,
            ..id(42)
        })
        .is_err());
    assert_eq!(record.write_references(1024).unwrap(), None);
    let originals = restored.write_references(1024).unwrap().unwrap();
    assert_eq!(originals.redo_event_id, [10; 16]);
    assert_eq!(originals.proposal_event_id, [20; 16]);
    assert_ne!(
        originals.canonical_redo_ref,
        originals.canonical_proposal_ref
    );
    assert_eq!(committed.write_references(1024).unwrap(), Some(originals));
    let link = restored.write_commit().unwrap();
    let evidence = link.require_receipt(&receipt).unwrap();
    assert_eq!(evidence.commit_fingerprint, [29; 32]);
    assert_eq!(evidence.committed_head_revision, 5);
    assert_eq!(evidence.namespace_revision, Some(3));
    for mutation in 0..7 {
        let mut changed = receipt.clone();
        let SourceOutcome::ManagedIcebergCatalog(outcome) = &mut changed.outcome else {
            unreachable!()
        };
        match mutation {
            0 => changed.intent_sha256[0] ^= 1,
            1 => changed.operation_id[0] ^= 1,
            2 => changed.absolute_deadline.epoch_second += 1,
            3 => changed.applied_revision += 1,
            4 => outcome.table_uuid[1] ^= 1,
            5 => outcome.head_revision += 1,
            _ => outcome.metadata_location.push('x'),
        }
        assert!(link.require_receipt(&changed).is_err());
    }
}

#[test]
fn valid_source_receipt_cannot_be_spliced_into_another_query() {
    for mutation in 0..5 {
        let (mut record, cmd, receipt) = sample();
        let QueryJournalRecord::Accepted { value, .. } = &mut record else {
            unreachable!()
        };
        match mutation {
            0 => value.original_owner.fence += 1,
            1 => value.original_owner.coordinator_certificate_sha256[0] ^= 1,
            2 => value.subject.tenant.push('x'),
            3 => value.subject.principal.push('x'),
            _ => value.accepted.acceptance_sha256[0] ^= 1,
        }
        let mut changed = custody(sample().0, cmd.intent_sha256);
        let QueryJournalRecord::Accepted { value: target, .. } = &mut changed else {
            unreachable!()
        };
        *target = value.clone();
        assert!(changed
            .bind_write_commit(&cmd, &receipt, id(42), 1024)
            .is_err());
    }
}

fn custody(mut record: QueryJournalRecord, source_sha: Hash) -> QueryJournalRecord {
    use crate::journal::command::{JournalEventSelector, QueryJournalIntent};
    let (_, admission) = super::super::tests::ordinary();
    let (base, _, route, anchor) = super::super::tests::fixture();
    let owner = base.original_owner.clone();
    let policy = QueryJournalProviderPolicy {
        provider: base.accepted.frame.provider,
        scope_sha256: [5; 32],
        key_prefix: "journal".into(),
        signer_sha256: [21; 32],
        maximum_event_bytes: 1024,
    };
    let actor = JournalProviderActor {
        certificate_sha256: [22; 32],
        enrollment_revision: 3,
    };
    let current = CurrentDdlOwner {
        identity: &owner,
        anchor: &anchor,
        execution_route: &route,
    };
    let now = InstantValue {
        epoch_second: 15,
        nano: 0,
    };
    let deadline = InstantValue {
        epoch_second: 20,
        nano: 0,
    };
    for (n, source_intent_sha256) in [(10u8, None), (20, Some(source_sha))] {
        let step = |i| id(u64::from(n) + i);
        let target = ImmutableObjectTarget {
            provider: policy.provider,
            scope_sha256: policy.scope_sha256,
            size_bytes: 42,
            content_sha256: [6; 32],
            object_key: format!(
                "journal/{}/{}/{}.json",
                crate::source::publication::hex(&Sha256::digest(b"query").into()),
                format!("{n:02x}").repeat(16),
                "06".repeat(32)
            ),
        };
        let draft = QueryWriteDraft {
            owner: owner.clone(),
            event_id: [n; 16],
            acceptance_sha256: [9; 32],
            commit_fingerprint: [29; 32],
            source_intent_sha256,
            target: target.clone(),
        };
        let hash = draft.commitment(1024).unwrap();
        let op = QueryJournalIntent::Start {
            selector: JournalEventSelector {
                query_id: "query".into(),
                event_id: [n; 16],
                draft_sha256: hash,
            },
            actor: actor.clone(),
            terminal: false,
        }
        .operation_id()
        .unwrap();
        let original = QueryJournalIntent::ReserveWrite(draft.clone());
        let encoded = original.encode_body().unwrap();
        assert_eq!(QueryJournalIntent::decode_body(&encoded).unwrap(), original);
        let pending = record
            .reserve_write(draft, &policy, &current, &route, now, step(0))
            .unwrap();
        assert_eq!(pending.future_receipt_count(), 9);
        assert_eq!(
            pending
                .selected_transfer_observation(false, 1024)
                .unwrap()
                .canonical_original_reserve_body,
            encoded
        );
        let started = pending
            .start(
                false,
                &op,
                actor.clone(),
                &policy,
                Some(&admission),
                &current,
                &route,
                now,
                deadline,
                step(1),
            )
            .unwrap();
        let start =
            JournalTransfer::start_commitment(hash, &op, &actor, &target, deadline, 1024).unwrap();
        let revision = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key,
            version_id: "v1".into(),
            size_bytes: target.size_bytes,
            content_sha256: target.content_sha256,
        };
        let ack = started
            .acknowledge(false, &actor, start, revision.clone(), 1024, step(2))
            .unwrap();
        let verified = ack
            .verify(
                false,
                start,
                &revision,
                hash,
                &policy,
                Some(&admission),
                &current,
                &route,
                now,
                actor.clone(),
                step(3),
            )
            .unwrap();
        record = verified
            .commit(&policy, &admission, &current, &route, now, step(4))
            .unwrap();
        for (i, state) in [&pending, &started, &ack, &verified, &record]
            .into_iter()
            .enumerate()
        {
            let bytes = state.encode(step(i as u64).index, 1024).unwrap();
            assert_eq!(QueryJournalRecord::decode(&bytes, 1024).unwrap().1, *state);
            assert!(!state.permits_retirement());
            assert_eq!(state.future_receipt_count(), 9 - i as u64);
        }
    }
    record
}
