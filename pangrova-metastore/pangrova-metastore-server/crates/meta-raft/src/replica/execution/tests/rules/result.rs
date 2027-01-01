// SPDX-License-Identifier: Apache-2.0
//! Real signed issuer and two distinct transport identities. The immutable object
//! version is supplied by a fixture provider, not a cloud storage qualification.
use super::*;
use meta_protocol::{
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    source::policy::source_scope_policy_key,
};

fn observe(
    input: &input::Discovery<'_>,
    f: &QualifiedExecutionFixture,
    query: &QualityResultQuery,
) -> Option<QualityResultState> {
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
    meta_state_machine::source::read_quality_result(
        &db.read_view().unwrap(),
        generation(db),
        applied,
        input.route,
        query,
        &transport,
        time(&f.root, 5),
        membership,
        input.limits,
    )
    .unwrap()
    .map(|v| v.state)
}

pub(super) struct Committed {
    query: QualityResultQuery,
    cmd: SourceAuthorityCommand,
    event: [u8; 32],
    revision: u64,
    original: ImmutableObjectRef,
}

impl Committed {
    pub(super) fn write_permit(&self) -> meta_protocol::managed::iceberg::IcebergWritePermit {
        let SourceIntent::QualityResult(intent) = &self.cmd.intent else {
            unreachable!()
        };
        let req = &intent.request;
        meta_protocol::managed::iceberg::IcebergWritePermit {
            generated: None,
            stream: None,
            native_preparation_sha256: None,
            owner: req.owner.clone(),
            acceptance_sha256: req.acceptance_sha256,
            authorization_revision: req.authorization_revision,
            commit_fingerprint: req.write_gate.as_ref().unwrap().commit_fingerprint,
            rule_revision: req.rule_revision,
            proof: Some(WriteQualityProof {
                event_sha256: self.event,
                applied_revision: self.revision,
                content_sha256: intent.draft.target.content_sha256,
                source_sha256: intent.draft.source_sha256,
            }),
        }
    }

    pub(super) async fn after_takeover(
        &self,
        input: &input::Discovery<'_>,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
    ) {
        assert!(matches!(
            observe(input, f, &self.query),
            Some(QualityResultState::Committed { .. })
        ));
        denied(submit(sm, f, &self.cmd).await);
        self.check(input.db);
    }
    pub(super) async fn after_drop(
        &self,
        input: &input::Discovery<'_>,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
    ) {
        let db = input.db;
        assert!(observe(input, f, &self.query).is_none());
        denied(submit(sm, f, &self.cmd).await);
        self.check(db);
    }
    fn check(&self, db: &GroupDb) {
        use meta_protocol::source::input::FrameTransferPhase;
        let g = generation(db);
        let (at, QualityCell::Result(event)) = QualityCell::decode(&value(
            db,
            Family::State,
            &quality_result_key(g, &self.event).unwrap(),
        ))
        .unwrap() else {
            panic!("missing result");
        };
        assert_eq!(at, self.revision);
        assert_eq!(event.committed.unwrap().0.index, at);
        assert!(
            matches!(&event.phase,FrameTransferPhase::Verified{revision,..} if *revision==self.original)
        );
        let index = event.index();
        assert_eq!(
            QualityCell::decode(&value(db, Family::State, &index.key(g).unwrap())).unwrap(),
            (at, index)
        );
    }
}

pub(super) enum Mode {
    Manual,
    Write,
    Schedule(meta_protocol::source::query::ScheduledRun),
}

pub(super) async fn exercise(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    session: &Foreground<'_>,
    scope: &QualityScope,
    ids: &[u64],
    provider_enrollment_revision: u64,
    input: &input::Discovery<'_>,
    selection: Option<meta_protocol::managed::iceberg::IcebergInputRequest>,
    mode: Mode,
) -> Committed {
    let write = matches!(mode, Mode::Write);
    let scheduled = if let Mode::Schedule(run) = mode {
        Some(run)
    } else {
        None
    };
    let db = session.db;
    let route = session.route;
    let (_, policy) = SourceScopePolicy::decode(&value(
        db,
        Family::State,
        &source_scope_policy_key(generation(db)).unwrap(),
    ))
    .unwrap();
    let rule_id = ids[0];
    let (serial, execution) = if ids.len() == 1 {
        (87, "quality-run")
    } else {
        (90, "quality-batch")
    };
    let (owner, admission, acceptance_sha256) = if let Some(run) = scheduled {
        Box::pin(session.begin_origin(
            sm,
            f,
            92,
            run.query_id(&scope.target.tenant),
            meta_protocol::source::query::QueryOrigin::ScheduledRun(run),
        ))
        .await
    } else {
        session.begin(sm, f, serial, execution.into()).await
    };
    let request = QualityResultRequest {
        write_gate: write.then_some(WriteQualityEvidence {
            catalog_revision: scope.catalog_revision,
            expected_head_revision: 1,
            commit_fingerprint: [55; 32],
            issuer_certificate_sha256: session.issuer.issuer_certificate_sha256,
            issuer_enrollment_revision: session.issuer.enrollment_revision,
            measurements: vec![WriteQualityMeasurement {
                total_rows: 3,
                failed_rows: 1,
            }],
        }),
        scheduled_issuer: scheduled.map(|_| {
            (
                session.issuer.issuer_certificate_sha256,
                session.issuer.enrollment_revision,
            )
        }),
        owner,
        acceptance_sha256,
        principal: scope.principal.clone(),
        authorization_revision: scope.authorization_revision,
        target: scope.target.clone(),
        rule_revision: *ids.last().unwrap(),
        rule_ids: ids.to_vec(),
    };
    let event = request.event_sha256().unwrap();
    let body = br#"{"rows":3,"failed":1,"passed":false}"#;
    let content_sha256 = Sha256::digest(body).into();
    let target = ImmutableObjectTarget {
        provider: policy.frame_provider.provider,
        scope_sha256: policy.frame_provider.scope_sha256,
        object_key: format!(
            "{}/governance/quality/{}/{}.bin",
            policy.frame_provider.key_prefix,
            digest(&event),
            digest(&content_sha256)
        ),
        size_bytes: body.len() as i64,
        content_sha256,
    };
    let draft = QualityResultDraft {
        target: target.clone(),
        source_sha256: Sha256::digest(b"warehouse.raw.events/17/metadata/1.json").into(),
        provider_certificate_sha256: RESULT_CERT,
        provider_enrollment_revision,
    };
    let intent = |action| QualityResultIntent {
        request: request.clone(),
        draft: draft.clone(),
        action,
    };
    let build = |f: &QualifiedExecutionFixture, i: QualityResultIntent| {
        let (role, cert, _) = i.transport_subject();
        let op = i.operation_id().unwrap();
        let mut cmd = command(db, f, route, SourceIntent::QualityResult(Box::new(i)), op);
        cmd.transport_actor = transport_for_fixture(db, f, role, route, cert);
        cmd
    };
    let original = intent(QualityResultAction::Reserve);
    let reserve = build(f, original.clone());
    denied(submit(sm, f, &reserve).await);
    if scheduled.is_some() {
        Box::pin(reserve_work(db, sm, f, &request.owner, 15)).await;
        // A rename preserves UUID ownership but must invalidate the previous request target.
        for axis in 0..2 {
            let mut changed = original.clone();
            let target = &mut changed.request.target;
            if axis == 0 {
                target.schema.push('x');
            } else {
                target.table.push('x');
            }
            denied(submit(sm, f, &build(f, changed)).await);
        }
        let mut wrong = reserve.clone();
        wrong.transport_actor =
            transport_for_fixture(db, f, RootActorRole::Coordinator, route, f.certificate);
        assert!(wrong.validate().is_err());
    } else {
        attest(
            db,
            sm,
            f,
            route,
            &admission,
            session.issuer,
            request.write_gate.as_ref().map_or_else(
                || original.statement_sha256().unwrap(),
                |gate| gate.selection(&request).statement_sha256().unwrap(),
            ),
        )
        .await;
        denied(submit(sm, f, &reserve).await);
        work(db, sm, f, &request.owner).await;
        if write {
            for axis in 0..4 {
                let mut changed = original.clone();
                let gate = changed.request.write_gate.as_mut().unwrap();
                match axis {
                    0 => gate.commit_fingerprint[0] ^= 1,
                    1 => gate.expected_head_revision += 1,
                    2 => gate.catalog_revision += 1,
                    _ => changed.request.rule_revision += 1,
                }
                denied(submit(sm, f, &build(f, changed)).await);
            }
            let mut wrong = reserve.clone();
            wrong.transport_actor =
                transport_for_fixture(db, f, RootActorRole::Coordinator, route, f.certificate);
            assert!(wrong.validate().is_err());
        }
    }
    if let Some(selection) = selection {
        Box::pin(input.borrow(sm, f, &request, selection)).await;
    }
    let query = QualityResultQuery {
        scope: scope.clone(),
        execution_id: request.owner.execution_id.clone(),
        rule_id,
        write_measurement: false,
    };
    assert!(matches!(
        observe(input, f, &query),
        Some(QualityResultState::Absent)
    ));
    let reserved = receipt(submit(sm, f, &reserve).await);
    if write {
        assert!(observe(input, f, &query).is_none());
    } else {
        assert!(
            matches!(observe(input,f,&query),Some(QualityResultState::Pending(r)) if r==reserved.applied_revision)
        );
    }

    assert_eq!(receipt(submit(sm, f, &reserve).await), reserved);
    let mut forged = original.clone();
    forged.draft.source_sha256[0] ^= 1;
    let changed = build(f, forged);
    assert_eq!(changed.operation_id, reserve.operation_id);
    denied(submit(sm, f, &changed).await);
    let start = build(f, intent(QualityResultAction::Start));
    let mut wrong = start.clone();
    wrong.transport_actor = reserve.transport_actor.clone();
    // A role/certificate mismatch cannot be proposed as a committed command.
    assert!(wrong.validate().is_err());
    let issuer = session.issuer;
    wrong.transport_actor = transport_for_fixture(
        db,
        f,
        RootActorRole::AuthenticationIssuer,
        route,
        issuer.issuer_certificate_sha256,
    );
    let SourceIntent::QualityResult(altered) = &mut wrong.intent else {
        unreachable!()
    };
    altered.draft.provider_certificate_sha256 = issuer.issuer_certificate_sha256;
    altered.draft.provider_enrollment_revision = issuer.enrollment_revision;
    if scheduled.is_some() || write {
        assert!(wrong.digest().is_err());
    } else {
        wrong.intent_sha256 = wrong.digest().unwrap();
        wrong.validate().unwrap();
        denied(submit(sm, f, &wrong).await);
    }
    let first = submit(sm, f, &start).await;
    let TypedResponse::QualityResultEntered { receipt: started } = first else {
        panic!("expected unique provider START, got {first:?}");
    };
    assert!(
        matches!(&started.outcome,SourceOutcome::QualityResult(o) if o.start_sha256==Some(start.intent_sha256) && o.event_sha256==event)
    );
    snapshot(sm, f).await;
    assert_eq!(receipt(submit(sm, f, &start).await), started);
    let proof = QualityResultProof {
        start_sha256: start.intent_sha256,
        revision: ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key,
            version_id: "result-version-1".into(),
            size_bytes: target.size_bytes,
            content_sha256,
        },
    };
    let mut mismatched = proof.clone();
    mismatched.start_sha256[0] ^= 1;
    let wrong = build(f, intent(QualityResultAction::Ack(mismatched)));
    denied(submit(sm, f, &wrong).await);
    let ack = build(f, intent(QualityResultAction::Ack(proof.clone())));
    let acknowledged = receipt(submit(sm, f, &ack).await);
    assert_eq!(receipt(submit(sm, f, &ack).await), acknowledged);
    let mut other = proof.clone();
    other.revision.version_id = "other-version".into();
    let wrong = build(f, intent(QualityResultAction::Verify(other)));
    denied(submit(sm, f, &wrong).await);
    let commit = build(f, intent(QualityResultAction::Commit(proof.clone())));
    denied(submit(sm, f, &commit).await);
    let verify = build(f, intent(QualityResultAction::Verify(proof.clone())));
    let verified = receipt(submit(sm, f, &verify).await);
    if write {
        assert!(observe(input, f, &query).is_none());
    } else {
        assert!(
            matches!(observe(input,f,&query),Some(QualityResultState::Pending(r)) if r==verified.applied_revision)
        );
    }

    let committed = receipt(submit(sm, f, &commit).await);
    assert!(
        matches!(&committed.outcome,SourceOutcome::QualityResult(o) if o.action==5 && o.committed_at==Some(time(&f.root,5)) && o.content_sha256==content_sha256)
    );
    snapshot(sm, f).await;
    assert_eq!(receipt(submit(sm, f, &commit).await), committed);
    assert_eq!(receipt(submit(sm, f, &start).await), started);
    if write {
        assert!(observe(input, f, &query).is_none());
        let mut single = query.clone();
        single.write_measurement = true;
        assert!(matches!(observe(input, f, &single),
            Some(QualityResultState::WriteMeasurement {
                total_rows: 3, failed_rows: 1, committed_revision, rule_revision, ..
            }) if committed_revision == committed.applied_revision && rule_revision == rule_id));
        let mut foreign = single.clone();
        foreign.scope.principal = "foreign-owner".into();
        assert!(observe(input, f, &foreign).is_none());
        let mut revoked = single.clone();
        revoked.scope.authorization_revision += 1;
        assert!(observe(input, f, &revoked).is_none());
        let mut other = single.clone();
        other.rule_id += 1;
        assert!(observe(input, f, &other).is_none());
        let mut tenant = single;
        tenant.scope.target.tenant = "other-tenant".into();
        assert!(observe(input, f, &tenant).is_none());
        let state = Committed {
            query,
            cmd: commit,
            event,
            revision: committed.applied_revision,
            original: proof.revision,
        };
        state.check(db);
        return state;
    }
    let Some(QualityResultState::Committed {
        receipt,
        canonical_object_ref,
        source_sha256,
        acceptance_sha256: original_sha,
        rule_revision,
        rule_ids,
    }) = observe(input, f, &query)
    else {
        panic!("committed result lost after restart")
    };
    assert_eq!(*receipt, committed);
    assert_eq!(rule_revision, request.rule_revision);
    assert_eq!(rule_ids, ids);
    for &id in ids {
        let mut member = query.clone();
        member.rule_id = id;
        let Some(QualityResultState::Committed {
            receipt,
            canonical_object_ref: original,
            ..
        }) = observe(input, f, &member)
        else {
            panic!("missing batch member")
        };
        assert_eq!(*receipt, committed);
        assert_eq!(original, canonical_object_ref);
    }
    assert_eq!(source_sha256, original.draft.source_sha256);
    assert_eq!(original_sha, acceptance_sha256);
    assert!(canonical_object_ref.ends_with(&content_sha256));
    for axis in 0..5 {
        let mut changed = query.clone();
        match axis {
            0 => changed.scope.principal.push('x'),
            1 => changed.scope.target.tenant.push('x'),
            2 => changed.scope.target.table_uuid[0] ^= 1,
            3 => changed.scope.authorization_revision += 1,
            _ => changed.scope.catalog_revision += 1,
        }
        assert!(observe(input, f, &changed).is_none());
    }
    let state = Committed {
        query,
        cmd: commit,
        event,
        revision: committed.applied_revision,
        original: proof.revision,
    };
    state.check(db);
    state
}

/// A later manual RUN publishes both rows once. Retirement of a sibling
/// prevents reading its bytes through the surviving rule.
pub(super) async fn batch(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    session: &Foreground<'_>,
    scope: &QualityScope,
    first: u64,
    provider: u64,
    input: &input::Discovery<'_>,
) -> Committed {
    let second = Box::pin(sibling(
        sm,
        f,
        session,
        scope,
        89,
        QualityMutation::Create(QualityDefinition {
            name: "above".into(),
            expression: "id > 1".into(),
            severity: QualitySeverity::Error,
            message: None,
            schedule: None,
        }),
    ))
    .await;
    let result = Box::pin(exercise(
        sm,
        f,
        session,
        scope,
        &[first, second],
        provider,
        input,
        None,
        Mode::Manual,
    ))
    .await;
    Box::pin(sibling(
        sm,
        f,
        session,
        scope,
        91,
        QualityMutation::Drop {
            name: "above".into(),
            rule_id: second,
        },
    ))
    .await;
    snapshot(sm, f).await;
    result.after_drop(input, sm, f).await;
    result
}

async fn sibling(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    session: &Foreground<'_>,
    scope: &QualityScope,
    serial: u8,
    mutation: QualityMutation,
) -> u64 {
    let (owner, admission, acceptance_sha256) =
        session.begin(sm, f, serial, format!("rule-{serial}")).await;
    let intent = QualityIntent {
        owner,
        acceptance_sha256,
        principal: scope.principal.clone(),
        authorization_revision: scope.authorization_revision,
        target: scope.target.clone(),
        mutation,
    };
    attest(
        session.db,
        sm,
        f,
        session.route,
        &admission,
        session.issuer,
        intent.statement_sha256().unwrap(),
    )
    .await;
    work(session.db, sm, f, &intent.owner).await;
    let op = intent.operation_id().unwrap();
    let cmd = command(
        session.db,
        f,
        session.route,
        SourceIntent::Quality(Box::new(intent)),
        op,
    );
    receipt(submit(sm, f, &cmd).await).applied_revision
}

pub(super) async fn refuse_altered(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    session: &Foreground<'_>,
    run: meta_protocol::source::query::ScheduledRun,
    next: Option<i64>,
) {
    use meta_protocol::source::{
        query::{FreezeQueryIntent, QueryOrigin},
        session::SqlProperties,
    };
    for axis in 0..if next.is_some() { 2 } else { 6 } {
        let mut other = run;
        match (next, axis) {
            (Some(epoch), 0) => other.epoch = epoch,
            (Some(_), _) => (),
            (_, 0) => other.epoch += 1,
            (_, 1) => other.holder_token += 1,
            (_, 2) => other.holder_generation += 1,
            (_, 3) => other.authorization_revision += 1,
            (_, 4) => other.rule_revision += 1,
            _ => other.scheduled_epoch_second -= 1,
        }
        let query = other.query_id(&session.issuer.owner.tenant);
        let freeze = FreezeQueryIntent {
            actor: session.issuer.clone(),
            query_operation_id: query.as_bytes().to_vec(),
            origin: QueryOrigin::ScheduledRun(other),
            raw_request_fingerprint: Sha256::digest(query.as_bytes()).into(),
            effective_properties: SqlProperties(vec![]),
        };
        let operation = freeze.shared_operation_id().unwrap();
        denied(
            Box::pin(source_fixture_command(
                session.db,
                sm,
                f,
                session.route,
                session.issuer.issuer_certificate_sha256,
                SourceIntent::FreezeQuery(freeze),
                operation,
                5,
            ))
            .await,
        );
    }
}

pub(super) async fn audit(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    session: &Foreground<'_>,
    scope: &QualityScope,
    run: meta_protocol::source::query::ScheduledRun,
) -> SourceAuthorityCommand {
    let transport = transport_for_fixture(
        session.db,
        f,
        RootActorRole::Coordinator,
        session.route,
        f.certificate,
    );
    let intent = QualityAuditIntent {
        certificate_sha256: f.certificate,
        enrollment_revision: transport.enrollment_revision,
        holder: f.coordinator.clone(),
        epoch: run.epoch,
        tenant: scope.target.tenant.clone(),
        table_uuid: scope.target.table_uuid,
        rule_id: run.rule_id,
        scheduled_epoch_second: run.scheduled_epoch_second,
        report: 2,
    };
    fn build(
        session: &Foreground<'_>,
        f: &QualifiedExecutionFixture,
        i: QualityAuditIntent,
    ) -> SourceAuthorityCommand {
        let op = i.operation_id();
        command(
            session.db,
            f,
            session.route,
            SourceIntent::QualityAudit(Box::new(i)),
            op,
        )
    }
    for axis in 0..6 {
        let mut other = intent.clone();
        match axis {
            0 => other.tenant.push('x'),
            1 => other.table_uuid[0] ^= 1,
            2 => other.holder.token += 1,
            3 => other.epoch += 1,
            4 => other.scheduled_epoch_second += 1,
            _ => other.holder.identity.coordinator_id.push('x'),
        }
        let cmd = build(session, f, other);
        denied(submit(sm, f, &cmd).await);
    }
    let cmd = build(session, f, intent.clone());
    let observed = receipt(submit(sm, f, &cmd).await);
    let SourceOutcome::QualityAudit(ref fact) = observed.outcome else {
        panic!("expected audit")
    };
    assert!(intent.matches_outcome(fact));
    assert_eq!(fact.observed, QualityObservation::Accepted);
    assert!(fact.evidence_revision < observed.applied_revision);
    assert_eq!(receipt(submit(sm, f, &cmd).await), observed);
    cmd
}
