// SPDX-License-Identifier: Apache-2.0
//! Real signed issuer and two distinct transport identities. The immutable object
//! version is supplied by a fixture provider, not a cloud storage qualification.
use super::*;
use meta_protocol::{
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    source::policy::source_scope_policy_key,
};

pub(super) struct Committed {
    cmd: SourceAuthorityCommand,
    event: [u8; 32],
    revision: u64,
    original: ImmutableObjectRef,
}

impl Committed {
    pub(super) async fn after_drop(
        &self,
        db: &GroupDb,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
    ) {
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

pub(super) async fn exercise(
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    session: &Foreground<'_>,
    scope: &QualityScope,
    rule_id: u64,
    provider_enrollment_revision: u64,
    input: &input::Discovery<'_>,
    selection: meta_protocol::managed::iceberg::IcebergInputRequest,
) -> Committed {
    let db = session.db;
    let route = session.route;
    let (_, policy) = SourceScopePolicy::decode(&value(
        db,
        Family::State,
        &source_scope_policy_key(generation(db)).unwrap(),
    ))
    .unwrap();
    let (owner, admission, acceptance_sha256) =
        session.begin(sm, f, 87, "quality-run".into()).await;
    let request = QualityResultRequest {
        owner,
        acceptance_sha256,
        principal: scope.principal.clone(),
        authorization_revision: scope.authorization_revision,
        target: scope.target.clone(),
        rule_id,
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
    attest(
        db,
        sm,
        f,
        route,
        &admission,
        session.issuer,
        original.statement_sha256().unwrap(),
    )
    .await;
    denied(submit(sm, f, &reserve).await);
    work(db, sm, f, &request.owner).await;
    Box::pin(input.borrow(sm, f, &request, selection)).await;
    let reserved = receipt(submit(sm, f, &reserve).await);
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
    wrong.intent_sha256 = wrong.digest().unwrap();
    wrong.validate().unwrap();
    denied(submit(sm, f, &wrong).await);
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
    receipt(submit(sm, f, &verify).await);
    let committed = receipt(submit(sm, f, &commit).await);
    assert!(
        matches!(&committed.outcome,SourceOutcome::QualityResult(o) if o.action==5 && o.committed_at==Some(time(&f.root,5)) && o.content_sha256==content_sha256)
    );
    snapshot(sm, f).await;
    assert_eq!(receipt(submit(sm, f, &commit).await), committed);
    assert_eq!(receipt(submit(sm, f, &start).await), started);
    let state = Committed {
        cmd: commit,
        event,
        revision: committed.applied_revision,
        original: proof.revision,
    };
    state.check(db);
    state
}
