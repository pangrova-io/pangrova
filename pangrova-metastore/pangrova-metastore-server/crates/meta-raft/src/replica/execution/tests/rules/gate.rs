// SPDX-License-Identifier: Apache-2.0
use super::*;

fn inspect(
    input: &input::Discovery<'_>,
    f: &QualifiedExecutionFixture,
    query: &WriteQualityQuery,
) -> Option<QualityRead> {
    let db = input.db;
    let transport = transport_for_fixture(
        db,
        f,
        RootActorRole::Coordinator,
        input.route,
        f.certificate,
    );
    let applied =
        PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
    let membership = PersistedStoredMembership::decode(
        &value(db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
        input.member,
    )
    .unwrap();
    meta_state_machine::source::read_write_quality_rules(
        &db.read_view().unwrap(),
        generation(db),
        applied,
        input.route,
        query,
        &transport,
        time(&f.root, 5),
        membership,
        input.limits,
        &rustls::crypto::aws_lc_rs::default_provider(),
    )
    .unwrap()
}

pub(super) async fn exercise(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    session: &Foreground<'_>,
    input: &input::Discovery<'_>,
    scope: &QualityScope,
    id: u64,
) {
    let (owner, admission, acceptance_sha256) =
        session.begin(sm, f, 117, "insert-gate".into()).await;
    let gate = WriteQualityQuery {
        owner,
        scope: scope.clone(),
        acceptance_sha256,
        commit_fingerprint: [53; 32],
        expected_head_revision: 1,
    };
    assert!(inspect(input, f, &gate).is_none());
    attest(
        input.db,
        sm,
        f,
        input.route,
        &admission,
        session.issuer,
        gate.statement_sha256().unwrap(),
    )
    .await;
    assert!(inspect(input, f, &gate).is_none());
    work(input.db, sm, f, &gate.owner).await;
    let facts = inspect(input, f, &gate).expect("accepted write with issuer-bound gate");
    assert_eq!(facts.rows.len(), 1);
    assert_eq!(facts.rows[0].owner.rule_id, id);
    assert_eq!(facts.rule_revision, id);
    assert!(facts.next_name.is_none());
    for axis in 0..10 {
        let mut wrong = gate.clone();
        match axis {
            0 => wrong.scope.target.tenant.push('x'),
            1 => wrong.scope.target.table_uuid[0] ^= 1,
            2 => wrong.owner.fence += 1,
            3 => wrong.scope.principal.push('x'),
            4 => wrong.acceptance_sha256[0] ^= 1,
            5 => wrong.commit_fingerprint[0] ^= 1,
            6 => wrong.expected_head_revision += 1,
            7 => wrong.scope.authorization_revision += 1,
            8 => wrong.owner.coordinator_enrollment_revision += 1,
            _ => wrong.scope.target.schema.push('x'),
        }
        assert!(
            inspect(input, f, &wrong).is_none(),
            "changed gate axis {axis}"
        );
    }
}

pub(super) async fn publish(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    case: Case,
    session: &Foreground<'_>,
    result: &result::Committed,
    target: &QualityTarget,
    managed: &dyn Fn(&QualifiedExecutionFixture, Action, &str) -> SourceAuthorityCommand,
) {
    let permit = result.write_permit();
    let publish = |evidence| Action::CommitTable {
        namespace: target.schema.clone(),
        table: target.table.clone(),
        table_uuid: target.table_uuid,
        expected_head_revision: 1,
        expected_metadata_location: "s3://bucket/warehouse/17/metadata/1.json".into(),
        format_version: 2,
        next_metadata_location: "s3://bucket/warehouse/17/metadata/2.json".into(),
        permit: evidence,
    };
    let bare = managed(f, publish(None), "bare");
    denied(submit(sm, f, &bare).await);
    for axis in 0..4 {
        let mut wrong = permit.clone();
        match axis {
            0 => wrong.proof = None,
            1 => wrong.rule_revision += 1,
            2 => wrong.commit_fingerprint[0] ^= 1,
            _ => wrong.proof.as_mut().unwrap().content_sha256[0] ^= 1,
        }
        let cmd = managed(f, publish(Some(Box::new(wrong))), &format!("wrong-{axis}"));
        denied(Box::pin(submit(sm, f, &cmd)).await);
    }
    let cmd = managed(f, publish(Some(Box::new(permit.clone()))), "gated");
    // A successful measurement cannot stand in for either journal original.
    denied(Box::pin(submit(sm, f, &cmd)).await);
    Box::pin(session.write_original(sm, f, &permit, None)).await;
    denied(Box::pin(submit(sm, f, &cmd)).await);
    Box::pin(session.write_original(sm, f, &permit, Some(cmd.intent_sha256))).await;
    let reply = Box::pin(submit(sm, f, &cmd)).await;
    if matches!(case, Case::PublishGate) {
        denied(reply);
    } else {
        let accepted = receipt(reply);
        assert!(
            matches!(&accepted.outcome, SourceOutcome::ManagedIcebergCatalog(o) if o.head_revision == 2)
        );
        Box::pin(snapshot(sm, f)).await;
        assert_eq!(receipt(Box::pin(submit(sm, f, &cmd)).await), accepted);
    }
}
